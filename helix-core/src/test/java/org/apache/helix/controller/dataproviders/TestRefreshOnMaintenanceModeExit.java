package org.apache.helix.controller.dataproviders;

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

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.List;

import org.apache.helix.BaseDataAccessor;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixConstants;
import org.apache.helix.HelixException;
import org.apache.helix.HelixProperty;
import org.apache.helix.PropertyKey;
import org.apache.helix.PropertyType;
import org.apache.helix.common.ZkTestBase;
import org.apache.helix.manager.zk.ZKHelixDataAccessor;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A change that takes several writes is made in maintenance mode, and maintenance mode is exited
 * right after the last write. The controller reads the cluster data first and the maintenance
 * signal last. A refresh that reads the data in the middle of the change and the signal after the
 * exit must not hand the middle of the change to a pipeline that runs outside maintenance mode.
 */
public class TestRefreshOnMaintenanceModeExit extends ZkTestBase {
  private static final String INSTANCE_CHANGED_FIRST = "localhost_12918";
  private static final String INSTANCE_CHANGED_LAST = "localhost_12919";
  private static final String OLD_ZONE = "oldZone";
  private static final String NEW_ZONE = "newZone";

  private String _clusterName;
  private HelixAdmin _admin;

  @BeforeMethod
  public void beforeMethod(Method method) {
    _clusterName = CLUSTER_PREFIX + "_" + getShortClassName() + "_" + method.getName();
    _gSetupTool.addCluster(_clusterName, true);
    _admin = _gSetupTool.getClusterManagementTool();
    for (String instance : new String[]{INSTANCE_CHANGED_FIRST, INSTANCE_CHANGED_LAST}) {
      _gSetupTool.addInstanceToCluster(_clusterName, instance);
      setZone(instance, OLD_ZONE);
    }
    _admin.manuallyEnableMaintenanceMode(_clusterName, true, "", Collections.emptyMap());
  }

  @AfterMethod
  public void afterMethod() {
    deleteCluster(_clusterName);
  }

  /**
   * The previous refresh has seen the cluster in maintenance mode.
   */
  @Test
  public void testExitAfterRefreshInMaintenanceMode() {
    ExitingAccessor accessor = new ExitingAccessor(_clusterName, _baseAccessor);
    ResourceControllerDataProvider cache = new ResourceControllerDataProvider(_clusterName);
    cache.refresh(accessor);
    Assert.assertTrue(cache.isMaintenanceModeEnabled());
    Assert.assertEquals(zoneInCache(cache, INSTANCE_CHANGED_FIRST), OLD_ZONE);
    Assert.assertEquals(zoneInCache(cache, INSTANCE_CHANGED_LAST), OLD_ZONE);

    verifyRefreshThatOverlapsTheExit(cache, accessor);
  }

  /**
   * Maintenance mode is short enough that the first refresh that starts in it also overlaps the
   * exit, so no earlier refresh has seen the cluster in maintenance mode.
   */
  @Test
  public void testExitDuringFirstRefreshInMaintenanceMode() {
    ExitingAccessor accessor = new ExitingAccessor(_clusterName, _baseAccessor);
    ResourceControllerDataProvider cache = new ResourceControllerDataProvider(_clusterName);

    verifyRefreshThatOverlapsTheExit(cache, accessor);
  }

  /**
   * The read that follows the exit fails. The refresh has recorded the exit by then, and the failed
   * read has used up the change notifications, so the next refresh must still read everything.
   */
  @Test
  public void testFailedReadAfterExitIsRepeated() {
    ExitingAccessor accessor = new ExitingAccessor(_clusterName, _baseAccessor);
    ResourceControllerDataProvider cache = new ResourceControllerDataProvider(_clusterName);
    cache.refresh(accessor);
    Assert.assertTrue(cache.isMaintenanceModeEnabled());

    setZone(INSTANCE_CHANGED_FIRST, NEW_ZONE);
    cache.notifyDataChange(HelixConstants.ChangeType.INSTANCE_CONFIG);
    accessor.runBetweenInstanceConfigsAndMaintenanceSignal(() -> {
      setZone(INSTANCE_CHANGED_LAST, NEW_ZONE);
      _admin.manuallyEnableMaintenanceMode(_clusterName, false, "", Collections.emptyMap());
    });
    accessor.failNextInstanceConfigsReadAfterAction();

    try {
      cache.refresh(accessor);
      Assert.fail("The read of the instance configs after the exit should have failed");
    } catch (HelixException expected) {
      Assert.assertTrue(accessor.hasRun(), "The exit was not placed inside the refresh");
    }

    cache.refresh(accessor);

    Assert.assertFalse(cache.isMaintenanceModeEnabled());
    Assert.assertEquals(zoneInCache(cache, INSTANCE_CHANGED_FIRST), NEW_ZONE);
    Assert.assertEquals(zoneInCache(cache, INSTANCE_CHANGED_LAST), NEW_ZONE,
        "The refresh after a failed read kept data from before the exit");
  }

  private void verifyRefreshThatOverlapsTheExit(ResourceControllerDataProvider cache,
      ExitingAccessor accessor) {
    // The first write of the change. The controller has been notified of it.
    setZone(INSTANCE_CHANGED_FIRST, NEW_ZONE);
    cache.notifyDataChange(HelixConstants.ChangeType.INSTANCE_CONFIG);
    // The last write of the change and the exit happen after the refresh has read the instance
    // configs and before it reads the maintenance signal. The notification of the last write has
    // not reached the controller yet.
    accessor.runBetweenInstanceConfigsAndMaintenanceSignal(() -> {
      setZone(INSTANCE_CHANGED_LAST, NEW_ZONE);
      _admin.manuallyEnableMaintenanceMode(_clusterName, false, "", Collections.emptyMap());
    });

    cache.refresh(accessor);

    Assert.assertTrue(accessor.hasRun(), "The exit was not placed inside the refresh");
    Assert.assertFalse(cache.isMaintenanceModeEnabled());
    Assert.assertEquals(zoneInCache(cache, INSTANCE_CHANGED_FIRST), NEW_ZONE);
    Assert.assertEquals(zoneInCache(cache, INSTANCE_CHANGED_LAST), NEW_ZONE,
        "The refresh that saw the exit from maintenance mode kept data from before the exit");
  }

  private void setZone(String instance, String zone) {
    InstanceConfig instanceConfig = _admin.getInstanceConfig(_clusterName, instance);
    instanceConfig.setZoneId(zone);
    Assert.assertTrue(_admin.setInstanceConfig(_clusterName, instance, instanceConfig));
  }

  private static String zoneInCache(ResourceControllerDataProvider cache, String instance) {
    return cache.getInstanceConfigMap().get(instance).getZoneId();
  }

  /**
   * Runs an action once, at the first read of the maintenance signal that follows a read of the
   * instance configs.
   */
  private static class ExitingAccessor extends ZKHelixDataAccessor {
    private Runnable _action;
    private boolean _instanceConfigsRead;
    private boolean _hasRun;
    private boolean _failNextInstanceConfigsReadAfterAction;

    ExitingAccessor(String clusterName, BaseDataAccessor<ZNRecord> baseDataAccessor) {
      super(clusterName, baseDataAccessor);
    }

    void runBetweenInstanceConfigsAndMaintenanceSignal(Runnable action) {
      _action = action;
      _instanceConfigsRead = false;
      _hasRun = false;
    }

    boolean hasRun() {
      return _hasRun;
    }

    /**
     * Makes the first read of the instance configs that follows the action fail, once.
     */
    void failNextInstanceConfigsReadAfterAction() {
      _failNextInstanceConfigsReadAfterAction = true;
    }

    @Override
    public List<String> getChildNames(PropertyKey key) {
      boolean isInstanceConfigs = key.getPath().equals(keyBuilder().instanceConfigs().getPath());
      if (isInstanceConfigs && _hasRun && _failNextInstanceConfigsReadAfterAction) {
        _failNextInstanceConfigsReadAfterAction = false;
        throw new HelixException("Failing the read of the instance configs for the test");
      }
      List<String> childNames = super.getChildNames(key);
      if (isInstanceConfigs) {
        _instanceConfigsRead = true;
      }
      return childNames;
    }

    @Override
    public <T extends HelixProperty> T getProperty(PropertyKey key) {
      if (key.getType() == PropertyType.MAINTENANCE && _instanceConfigsRead && _action != null) {
        Runnable action = _action;
        _action = null;
        action.run();
        _hasRun = true;
      }
      return super.getProperty(key);
    }
  }
}
