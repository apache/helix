package org.apache.helix.task;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.concurrent.TimeUnit;

import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixException;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.SystemPropertyKeys;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.manager.zk.ZKHelixManager;
import org.apache.helix.util.HelixUtil;
import org.apache.helix.zookeeper.api.client.HelixZkClient;
import org.apache.helix.zookeeper.zkclient.exception.ZkInterruptedException;
import org.apache.helix.task.TaskResult.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A wrapping {@link Runnable} used to manage the life-cycle of a user-defined {@link Task}
 * implementation.
 */
public class TaskRunner implements Runnable {
  private static final Logger LOG = LoggerFactory.getLogger(TaskRunner.class);
  private static final long INITIAL_STATE_UPDATE_RETRY_INTERVAL_MS = 100;
  private static final long MAX_STATE_UPDATE_RETRY_INTERVAL_MS = 1000;
  private static final long STATE_UPDATE_RETRY_DEADLINE_MARGIN_MS = 1000;
  private final HelixManager _manager;
  private final String _taskName;
  private final String _taskPartition;
  private final String _sessionId;
  private final String _instance;
  private final long _stateUpdateRetryDurationMs;
  // Synchronization object used to signal that the task has been scheduled on a thread.
  private final Object _startedSync = new Object();
  // Synchronization object used to signal that the task has finished.
  private final Object _doneSync = new Object();
  private final Task _task;
  // Stores the result of the task once it has finished.
  private volatile TaskResult _result = null;
  // If true, indicates that the task has started.
  private volatile boolean _started = false;
  // If true, indicates that the task was canceled due to a task timeout.
  private volatile boolean _timeout = false;
  // If true, indicates that the task has finished.
  private volatile boolean _done = false;
  private TaskStateModel _stateModel;


  public TaskRunner(Task task, String taskName, String taskPartition, String instance,
      HelixManager manager, String sessionId, TaskStateModel stateModel) {
    this(task, taskName, taskPartition, instance, manager, sessionId, stateModel,
        defaultStateUpdateRetryDurationMs(manager));
  }

  TaskRunner(Task task, String taskName, String taskPartition, String instance,
      HelixManager manager, String sessionId, TaskStateModel stateModel,
      long stateUpdateRetryDurationMs) {
    _task = task;
    _taskName = taskName;
    _taskPartition = taskPartition;
    _instance = instance;
    _manager = manager;
    _sessionId = sessionId;
    _stateModel = stateModel;
    _stateUpdateRetryDurationMs = stateUpdateRetryDurationMs;
  }

  @Override
  public void run() {
    try {
      signalStarted();
      try {
        _result = _task.run();
      } catch (ThreadDeath death) {
        throw death;
      } catch (Throwable t) {
        LOG.error("Problem running the task, report task as FAILED.", t);
        _result = new TaskResult(Status.FAILED, "Exception happened in running task: " + t.getMessage());
      }

      switch (_result.getStatus()) {
      case COMPLETED:
        updateCurrentState(TaskPartitionState.COMPLETED);
        break;
      case CANCELED:
        if (_timeout) {
          updateCurrentState(TaskPartitionState.TIMED_OUT);
        }
        // Else the state transition to CANCELED was initiated by the controller.
        break;
      case ERROR:
        updateCurrentState(TaskPartitionState.TASK_ERROR);
        break;
      case FAILED:
        updateCurrentState(TaskPartitionState.TASK_ERROR);
        break;
      case FATAL_FAILED:
        updateCurrentState(TaskPartitionState.TASK_ABORTED);
        break;
      default:
        throw new AssertionError("Unknown task result type: " + _result.getStatus().name());
      }
    } catch (Exception e) {
      LOG.error("Problem running the task, report task as FAILED.", e);
      _result =
          new TaskResult(Status.FAILED, "Exception happened in running task: " + e.getMessage());
      updateCurrentState(TaskPartitionState.TASK_ERROR);
    } finally {
      synchronized (_doneSync) {
        _done = true;
        _doneSync.notifyAll();
      }
    }
  }

  /**
   * Signals the task to cancel itself.
   */
  public void timeout() {
    if (!_done) {
      _timeout = true;
      cancel();
    }
  }

  /**
   * Signals the task to cancel itself.
   */
  public void cancel() {
    if (!_done) {
      _task.cancel();
    }
  }

  /**
   * Waits until the task has started.
   */
  public void waitTillStarted() {
    synchronized (_startedSync) {
      while (!_started) {
        try {
          _startedSync.wait();
        } catch (InterruptedException e) {
          throw new HelixException(
              String.format("Interrupted while waiting for task %s to start.", _taskPartition), e);
        }
      }
    }
  }

  /**
   * Waits until the task has finished, either normally or due to an
   * error/cancellation..
   */
  public TaskResult waitTillDone() {
    synchronized (_doneSync) {
      while (!_done) {
        try {
          _doneSync.wait();
        } catch (InterruptedException e) {
          throw new HelixException(
              String.format("Interrupted while waiting for task %s to complete.", _taskPartition),
              e);
        }
      }
    }
    return _result;
  }

  /**
   * Signals any threads waiting for this task to start.
   */
  private void signalStarted() {
    synchronized (_startedSync) {
      _started = true;
      _startedSync.notifyAll();
    }
  }

  /**
   * Requests the controller for a state transition.
   * @param state The state transition that is being requested.
   */
  private void updateCurrentState(TaskPartitionState state) {
    StateUpdateAccess access = getDataAccessorForCurrentSession();
    if (access.accessor == null) {
      return;
    }
    synchronized (_stateModel) {
      _stateModel.updateState(state.name());
      if (!setZKCurrentState(access.accessor, _instance, _sessionId, _taskName, _taskPartition, state)) {
        LOG.error(String.format(
            "Failed to set the requested state to %s for instance %s, session id %s, task partition %s.",
            state, _instance, _sessionId, _taskPartition));
      }
    }
  }

  /**
   * Gets an accessor for this task's session, retrying transient connection failures. A confirmed
   * stale session must not update its state model because the new session's reset takes over.
   * When ZK remains unavailable, the terminal update is lost. Leaving the state model unchanged
   * allows subsequent transitions from the persisted state to be processed. The deadline is checked between
   * attempts; a single accessor request may itself block for the configured connected-wait timeout,
   * so the total time can exceed the retry duration by that wait.
   */
  private StateUpdateAccess getDataAccessorForCurrentSession() {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(_stateUpdateRetryDurationMs);
    long retryIntervalMs = INITIAL_STATE_UPDATE_RETRY_INTERVAL_MS;
    while (true) {
      try {
        HelixDataAccessor accessor = _manager.getHelixDataAccessor();
        LiveInstance liveInstance = accessor.getProperty(accessor.keyBuilder().liveInstance(_instance));
        if (!_sessionId.equals(_manager.getSessionId()) || liveInstance == null
            || !_sessionId.equals(liveInstance.getEphemeralOwner())) {
          LOG.warn("Skipping stale state update for task {} in session {} because the live instance "
                  + "is missing or belongs to another session.", _taskPartition, _sessionId);
          return StateUpdateAccess.staleSession();
        }
        return StateUpdateAccess.available(accessor);
      } catch (ZkInterruptedException e) {
        Thread.currentThread().interrupt();
        LOG.warn("Interrupted while obtaining a connected data accessor for task {} in session {}.",
            _taskPartition, _sessionId);
        return StateUpdateAccess.unavailable();
      } catch (RuntimeException e) {
        if (Thread.currentThread().isInterrupted() || _stateModel.isShutdown()) {
          LOG.warn("Task runner is stopping; skipping state update for task {} in session {}.",
              _taskPartition, _sessionId);
          return StateUpdateAccess.unavailable();
        }
        long remainingNanos = deadline - System.nanoTime();
        if (remainingNanos <= 0) {
          LOG.error("Giving up on the state update for task {} in session {}: not connected.",
              _taskPartition, _sessionId, e);
          return StateUpdateAccess.unavailable();
        }
        long sleepMs = Math.min(retryIntervalMs,
            Math.max(1, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
        LOG.debug("Could not get a connected data accessor for task {} in session {}; retrying in {} ms.",
            _taskPartition, _sessionId, sleepMs);
        try {
          Thread.sleep(sleepMs);
        } catch (InterruptedException interruptedException) {
          Thread.currentThread().interrupt();
          LOG.warn("Interrupted while retrying the state update for task {} in session {}.",
              _taskPartition, _sessionId, interruptedException);
          return StateUpdateAccess.unavailable();
        }
        retryIntervalMs = Math.min(retryIntervalMs * 2, MAX_STATE_UPDATE_RETRY_INTERVAL_MS);
      }
    }
  }

  private static long defaultStateUpdateRetryDurationMs(HelixManager manager) {
    int sessionTimeoutMs = HelixUtil.getSystemPropertyAsInt(SystemPropertyKeys.ZK_SESSION_TIMEOUT,
        HelixZkClient.DEFAULT_SESSION_TIMEOUT);
    if (manager instanceof ZKHelixManager
        && ((ZKHelixManager) manager).getRealmAwareZkConnectionConfig() != null) {
      sessionTimeoutMs = ((ZKHelixManager) manager).getRealmAwareZkConnectionConfig().getSessionTimeout();
    }
    return Math.max(0L, 2L * sessionTimeoutMs);
  }

  private static class StateUpdateAccess {
    private final HelixDataAccessor accessor;
    private final boolean staleSession;

    private StateUpdateAccess(HelixDataAccessor accessor, boolean staleSession) {
      this.accessor = accessor;
      this.staleSession = staleSession;
    }

    private static StateUpdateAccess available(HelixDataAccessor accessor) {
      return new StateUpdateAccess(accessor, false);
    }

    private static StateUpdateAccess unavailable() {
      return new StateUpdateAccess(null, false);
    }

    private static StateUpdateAccess staleSession() {
      return new StateUpdateAccess(null, true);
    }
  }

  /**
   * Request a state change for a specific task.
   *
   * @param accessor  connected Helix data accessor
   * @param instance  the instance serving the task
   * @param sessionId the current session of the instance
   * @param resource  the job name
   * @param partition the task partition name
   * @param state     the requested state
   * @return true if the request was persisted, false otherwise
   */
  private boolean setZKCurrentState(HelixDataAccessor accessor, String instance,
      String sessionId, String resource, String partition, TaskPartitionState state) {
    LOG.debug(
        String.format("Updating current state %s for partition %s.", state, partition));
    try {
      PropertyKey.Builder keyBuilder = accessor.keyBuilder();
      PropertyKey key =
          Boolean.getBoolean(SystemPropertyKeys.TASK_CURRENT_STATE_PATH_DISABLED) ? keyBuilder
              .currentState(instance, sessionId, resource)
              : keyBuilder.taskCurrentState(instance, sessionId, resource);

      String prevState = _stateModel.getCurrentState();
      CurrentState currentStateDelta = new CurrentState(resource);
      currentStateDelta.setSessionId(sessionId);
      currentStateDelta.setStateModelDefRef(TaskConstants.STATE_MODEL_NAME);
      currentStateDelta.setState(partition, state.name());
      currentStateDelta.setInfo(partition, _result.getInfo());
      currentStateDelta.setPreviousState(partition, prevState);

      return accessor.updateProperty(key, currentStateDelta);
    } catch (Exception e) {
      LOG.error(String
          .format("Error when updating current state  to %s for partition %s.", state,
              partition), e);
      return false;
    }
  }
}
