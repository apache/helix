package org.apache.helix.integration.task;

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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.helix.AccessOption;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.PropertyKey;
import org.apache.helix.SystemPropertyKeys;
import org.apache.helix.TestHelper;
import org.apache.helix.ZkTestHelper;
import org.apache.helix.common.ZkTestBase;
import org.apache.helix.integration.manager.MockParticipantManager;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.task.Task;
import org.apache.helix.task.TaskResult;
import org.apache.helix.task.TaskPartitionState;
import org.apache.helix.task.TaskRunner;
import org.apache.helix.task.TaskStateModel;
import org.apache.helix.zookeeper.zkclient.ZkClient;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.data.Stat;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class TestTaskRunnerSessionExpiry extends ZkTestBase {
  private static final long SESSION_WAIT_MS = 10_000;
  private static final long WAIT_CONNECTED_TIMEOUT_MS = 300;

  @Test(timeOut = 30_000)
  public void testDoesNotWriteTerminalStateDuringSessionExpiry() throws Exception {
    String clusterName = CLUSTER_PREFIX + "_" + getShortClassName() + "_"
        + TestHelper.getTestMethodName();
    String instanceName = "participant_0";
    TestHelper.setupEmptyCluster(_gZkClient, clusterName);
    _gSetupTool.addInstanceToCluster(clusterName, instanceName);

    SessionGatedParticipantManager participant =
        new SessionGatedParticipantManager(ZK_ADDR, clusterName, instanceName);
    CountDownLatch taskStarted = new CountDownLatch(1);
    CountDownLatch finishTask = new CountDownLatch(1);
    Thread taskRunnerThread = null;
    Thread sessionExpiryThread = null;
    AtomicReference<Throwable> sessionExpiryFailure = new AtomicReference<>();
    try {
      participant.syncStart();
      String originalSessionId = participant.getSessionId();
      HelixDataAccessor accessor = participant.getHelixDataAccessor();
      PropertyKey.Builder keyBuilder = accessor.keyBuilder();
      PropertyKey liveInstanceKey = keyBuilder.liveInstance(instanceName);
      PropertyKey currentStateKey =
          keyBuilder.taskCurrentState(instanceName, originalSessionId, "job");

      LiveInstance originalLiveInstance = accessor.getProperty(liveInstanceKey);
      Assert.assertNotNull(originalLiveInstance);
      Assert.assertEquals(originalLiveInstance.getEphemeralOwner(), originalSessionId);

      TaskStateModel stateModel = Mockito.mock(TaskStateModel.class);
      Task task = new Task() {
        @Override
        public TaskResult run() {
          taskStarted.countDown();
          try {
            if (!finishTask.await(SESSION_WAIT_MS, TimeUnit.MILLISECONDS)) {
              throw new IllegalStateException("Timed out waiting to finish the task");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
          }
          return new TaskResult(TaskResult.Status.COMPLETED, "done");
        }

        @Override
        public void cancel() {
        }
      };

      TaskRunner runner = new TaskRunner(task, "job", "job_0", instanceName, participant,
          originalSessionId, stateModel);
      taskRunnerThread = new Thread(runner, "TestTaskRunnerSessionExpiry");
      taskRunnerThread.start();
      Assert.assertTrue(taskStarted.await(SESSION_WAIT_MS, TimeUnit.MILLISECONDS),
          "task should be running before the participant session expires");

      participant.blockNextSessionHandling();
      sessionExpiryThread = new Thread(() -> {
        try {
          ZkTestHelper.expireSession(participant.getZkClient());
        } catch (Throwable t) {
          sessionExpiryFailure.set(t);
        }
      }, "TestTaskRunnerSessionExpiry-expireSession");
      sessionExpiryThread.start();
      Assert.assertTrue(participant.awaitSessionHandling(SESSION_WAIT_MS, TimeUnit.MILLISECONDS),
          "the participant should enter its new-session handler");
      Assert.assertEquals(participant.getSessionId(), originalSessionId,
          "the manager still reports the old session until handleNewSession completes");
      Assert.assertTrue(TestHelper.verify(
          () -> participant.getHelixDataAccessor().getProperty(liveInstanceKey) == null,
          SESSION_WAIT_MS), "the expired session's LiveInstance should be gone during the handler");

      finishTask.countDown();
      runner.waitTillDone();
      taskRunnerThread.join(SESSION_WAIT_MS);
      Assert.assertFalse(taskRunnerThread.isAlive(), "task runner should finish");
      Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
      verify(stateModel, never()).updateState(anyString());
      Assert.assertNull(accessor.getBaseDataAccessor().get(currentStateKey.toString(), new Stat(),
          AccessOption.PERSISTENT), "the old session must not write a terminal CurrentState");

      participant.allowSessionHandling();
      Assert.assertTrue(
          participant.awaitSessionHandlingComplete(SESSION_WAIT_MS, TimeUnit.MILLISECONDS),
          "the participant should finish handling its new session");
      sessionExpiryThread.join(SESSION_WAIT_MS);
      Assert.assertFalse(sessionExpiryThread.isAlive(), "expireSession should return");
      Assert.assertNull(sessionExpiryFailure.get(), "session expiration should succeed");
      LiveInstance newLiveInstance = accessor.getProperty(liveInstanceKey);
      Assert.assertNotNull(newLiveInstance);
      Assert.assertFalse(originalSessionId.equals(newLiveInstance.getEphemeralOwner()));
    } finally {
      finishTask.countDown();
      participant.allowSessionHandling();
      if (taskRunnerThread != null) {
        taskRunnerThread.join(SESSION_WAIT_MS);
      }
      if (sessionExpiryThread != null) {
        sessionExpiryThread.join(SESSION_WAIT_MS);
      }
      if (participant.isSessionHandlingStarted()) {
        participant.awaitSessionHandlingComplete(SESSION_WAIT_MS, TimeUnit.MILLISECONDS);
      }
      if (participant.isConnected()) {
        participant.syncStop();
      }
      deleteCluster(clusterName);
    }
  }

  @Test(timeOut = 15_000)
  public void testRetriesTerminalStateUpdateAfterSameSessionReconnect() throws Exception {
    String clusterName = CLUSTER_PREFIX + "_" + getShortClassName() + "_"
        + TestHelper.getTestMethodName();
    String instanceName = "participant_0";
    String originalWaitTimeout = System.getProperty(SystemPropertyKeys.ZK_WAIT_CONNECTED_TIMEOUT);
    System.setProperty(SystemPropertyKeys.ZK_WAIT_CONNECTED_TIMEOUT,
        Long.toString(WAIT_CONNECTED_TIMEOUT_MS));
    TestHelper.setupEmptyCluster(_gZkClient, clusterName);
    _gSetupTool.addInstanceToCluster(clusterName, instanceName);

    MockParticipantManager participant =
        new MockParticipantManager(ZK_ADDR, clusterName, instanceName);
    CountDownLatch taskStarted = new CountDownLatch(1);
    CountDownLatch finishTask = new CountDownLatch(1);
    CountDownLatch disconnected = new CountDownLatch(1);
    AtomicReference<Throwable> connectionFailure = new AtomicReference<>();
    Thread runnerThread = null;
    Thread connectionThread = null;
    try {
      participant.syncStart();
      String originalSessionId = participant.getSessionId();
      HelixDataAccessor accessor = participant.getHelixDataAccessor();
      PropertyKey currentStateKey = accessor.keyBuilder()
          .taskCurrentState(instanceName, originalSessionId, "job");
      TaskStateModel stateModel = Mockito.mock(TaskStateModel.class);
      Task task = new Task() {
        @Override
        public TaskResult run() {
          taskStarted.countDown();
          try {
            if (!finishTask.await(SESSION_WAIT_MS, TimeUnit.MILLISECONDS)) {
              throw new IllegalStateException("Timed out waiting to finish the task");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
          }
          return new TaskResult(TaskResult.Status.COMPLETED, "done");
        }

        @Override
        public void cancel() {
        }
      };
      TaskRunner runner = new TaskRunner(task, "job", "job_0", instanceName, participant,
          originalSessionId, stateModel);
      runnerThread = new Thread(runner, "TestTaskRunnerSameSessionReconnect");
      runnerThread.start();
      Assert.assertTrue(taskStarted.await(SESSION_WAIT_MS, TimeUnit.MILLISECONDS));

      connectionThread = new Thread(() -> {
        try {
          ZkClient client = (ZkClient) participant.getZkClient();
          client.process(new WatchedEvent(EventType.None, KeeperState.Disconnected, null));
          disconnected.countDown();
          Thread.sleep(WAIT_CONNECTED_TIMEOUT_MS * 3);
          client.process(new WatchedEvent(EventType.None, KeeperState.SyncConnected, null));
        } catch (Throwable t) {
          connectionFailure.set(t);
        }
      }, "TestTaskRunnerSameSessionReconnect-stateChange");
      connectionThread.start();
      Assert.assertTrue(disconnected.await(SESSION_WAIT_MS, TimeUnit.MILLISECONDS));
      finishTask.countDown();

      Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
      runnerThread.join(SESSION_WAIT_MS);
      connectionThread.join(SESSION_WAIT_MS);
      Assert.assertFalse(runnerThread.isAlive());
      Assert.assertFalse(connectionThread.isAlive());
      Assert.assertNull(connectionFailure.get());
      Assert.assertEquals(participant.getSessionId(), originalSessionId);
      CurrentState currentState = accessor.getProperty(currentStateKey);
      Assert.assertNotNull(currentState);
      Assert.assertEquals(currentState.getState("job_0"), TaskPartitionState.COMPLETED.name());
    } finally {
      finishTask.countDown();
      if (connectionThread != null) {
        connectionThread.join(SESSION_WAIT_MS);
      }
      if (runnerThread != null) {
        runnerThread.join(SESSION_WAIT_MS);
      }
      if (participant.isConnected()) {
        participant.syncStop();
      }
      deleteCluster(clusterName);
      if (originalWaitTimeout == null) {
        System.clearProperty(SystemPropertyKeys.ZK_WAIT_CONNECTED_TIMEOUT);
      } else {
        System.setProperty(SystemPropertyKeys.ZK_WAIT_CONNECTED_TIMEOUT, originalWaitTimeout);
      }
    }
  }

  private static class SessionGatedParticipantManager extends MockParticipantManager {
    private final AtomicBoolean _blockNextSession = new AtomicBoolean();
    private final CountDownLatch _sessionHandlingStarted = new CountDownLatch(1);
    private final CountDownLatch _allowSessionHandling = new CountDownLatch(1);
    private final CountDownLatch _sessionHandlingComplete = new CountDownLatch(1);

    SessionGatedParticipantManager(String zkAddress, String clusterName, String instanceName) {
      super(zkAddress, clusterName, instanceName);
    }

    void blockNextSessionHandling() {
      _blockNextSession.set(true);
    }

    boolean awaitSessionHandling(long timeout, TimeUnit unit) throws InterruptedException {
      return _sessionHandlingStarted.await(timeout, unit);
    }

    boolean awaitSessionHandlingComplete(long timeout, TimeUnit unit) throws InterruptedException {
      return _sessionHandlingComplete.await(timeout, unit);
    }

    boolean isSessionHandlingStarted() {
      return _sessionHandlingStarted.getCount() == 0;
    }

    void allowSessionHandling() {
      _allowSessionHandling.countDown();
    }

    @Override
    public void handleNewSession(String sessionId) throws Exception {
      if (_blockNextSession.compareAndSet(true, false)) {
        _sessionHandlingStarted.countDown();
        if (!_allowSessionHandling.await(SESSION_WAIT_MS, TimeUnit.MILLISECONDS)) {
          throw new IllegalStateException("Timed out waiting to handle the new session");
        }
      }
      try {
        super.handleNewSession(sessionId);
      } finally {
        if (_sessionHandlingStarted.getCount() == 0) {
          _sessionHandlingComplete.countDown();
        }
      }
    }
  }
}
