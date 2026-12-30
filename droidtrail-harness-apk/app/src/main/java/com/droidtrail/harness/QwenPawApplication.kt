package com.droidtrail.harness

import android.app.Application
import android.util.Log
import com.droidtrail.harness.data.repository.AgentConfigRepository
import com.droidtrail.harness.data.repository.ConfigRepository
import com.droidtrail.harness.data.model.AdbEndpoint
import com.droidtrail.harness.data.model.AppLanguage
import com.droidtrail.harness.data.repository.DroidTrailSettingsRepository
import com.droidtrail.harness.service.adb.AdbManager
import com.droidtrail.harness.service.adb.AdbResult
import com.droidtrail.harness.service.agent.PrimaryDisplayVisibility
import com.droidtrail.harness.testing.DroidTrailRetentionCleaner
import com.droidtrail.harness.testing.NetworkRestrictionController
import com.droidtrail.harness.ui.setup.PermissionSetupNavigator
import dagger.hilt.android.HiltAndroidApp
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import javax.inject.Inject

@HiltAndroidApp
class QwenPawApplication : Application() {

    companion object {
        private const val TAG = "QwenPawApp"
        private const val RETENTION_CHECK_INTERVAL_MS = 24L * 60L * 60L * 1_000L
        private const val ADB_RETRY_INTERVAL_MS = 5_000L
        private const val ADB_HEALTH_CHECK_INTERVAL_MS = 30_000L
    }

    @Inject lateinit var configRepository: ConfigRepository
    @Inject lateinit var agentConfigRepository: AgentConfigRepository
    @Inject lateinit var adbManager: AdbManager
    @Inject lateinit var droidTrailSettingsRepository: DroidTrailSettingsRepository
    @Inject lateinit var retentionCleaner: DroidTrailRetentionCleaner
    @Inject lateinit var networkRestrictionController: NetworkRestrictionController
    @Inject lateinit var permissionSetupNavigator: PermissionSetupNavigator
    private val appScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    // Constructed only to trigger its init{} which registers the 5 A2A specialists into
    // A2ARegistry. Held to prevent garbage collection; the fields above already keep Hilt
    // singletons alive, but this one has no other consumer yet.
    @Inject lateinit var a2aSpecialistRegistrar: com.droidtrail.harness.a2a.A2ASpecialistRegistrar
    // Constructs to trigger init{}: installs A2AHttpClientImpl transport + syncs remote agent
    // endpoint cards into A2ARegistry (PC Agent etc.).
    @Inject lateinit var a2aRemoteWiring: com.droidtrail.harness.a2a.A2ARemoteWiring

    override fun onCreate() {
        super.onCreate()
        AppLanguage.initialize(this)
        registerActivityLifecycleCallbacks(permissionSetupNavigator)
        registerActivityLifecycleCallbacks(PrimaryDisplayVisibility)
        // Build the registrar eagerly so A2A specialists are registered at startup (its init{}
        // does the registration). Referencing it avoids lazy-deferral until first sendTask.
        @Suppress("UNUSED_EXPRESSION")
        a2aSpecialistRegistrar
        @Suppress("UNUSED_EXPRESSION")
        a2aRemoteWiring
        // Migrate legacy single-config to multi-profile format on first launch
        appScope.launch {
            configRepository.ensureMigrated()
            // Ensure at least the default agent exists
            agentConfigRepository.ensureDefaultAgent()
        }

        appScope.launch {
            droidTrailSettingsRepository.settingsFlow
                .map { it.adbServer }
                .distinctUntilChanged()
                .collectLatest { configuredServer ->
                    val endpoint = runCatching { AdbEndpoint.parse(configuredServer) }.getOrElse { error ->
                        Log.w(TAG, "Configured ADB endpoint is invalid: ${error.message}")
                        return@collectLatest
                    }
                    adbManager.configureAutoEndpoint(endpoint)
                    var nextHealthCheckAtMs = 0L
                    while (true) {
                        try {
                            val now = System.currentTimeMillis()
                            if (adbManager.isConnected && now >= nextHealthCheckAtMs) {
                                val health = adbManager.executeShell("echo droidtrail_adb_health")
                                nextHealthCheckAtMs = now + ADB_HEALTH_CHECK_INTERVAL_MS
                                if (health is AdbResult.Error) {
                                    Log.w(TAG, "Configured ADB health check failed: ${health.message}")
                                }
                            }
                            if (!adbManager.isConnected) {
                                adbManager.connectAutoIfDisconnected()
                            }
                            networkRestrictionController.recoverIfNeeded()
                            if (!adbManager.isConnected) {
                                Log.w(TAG, "Automatic ADB connection is unavailable")
                            }
                        } catch (error: Exception) {
                            Log.w(TAG, "Configured ADB connection failed: ${error.message}")
                        }
                        delay(ADB_RETRY_INTERVAL_MS)
                    }
                }
        }

        appScope.launch {
            droidTrailSettingsRepository.settingsFlow
                .map { it.autoClearFilesDays }
                .distinctUntilChanged()
                .collectLatest { retentionDays ->
                    while (true) {
                        runCatching { retentionCleaner.clean(retentionDays) }
                            .onSuccess { result ->
                                Log.i(TAG, "Retention cleanup removed=${result.removedFiles} retained=${result.retainedFiles}")
                            }
                            .onFailure { error -> Log.w(TAG, "Retention cleanup failed: ${error.message}") }
                        delay(RETENTION_CHECK_INTERVAL_MS)
                    }
                }
        }
    }
}
