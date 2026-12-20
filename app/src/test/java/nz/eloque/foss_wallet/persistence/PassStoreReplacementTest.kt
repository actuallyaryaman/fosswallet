package nz.eloque.foss_wallet.persistence

import android.content.Context
import androidx.compose.ui.graphics.Color
import androidx.core.content.edit
import androidx.core.graphics.createBitmap
import androidx.room3.Room
import androidx.room3.withWriteTransaction
import androidx.sqlite.driver.AndroidSQLiteDriver
import androidx.test.core.app.ApplicationProvider
import androidx.work.WorkManager
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import nz.eloque.foss_wallet.api.FailureReason
import nz.eloque.foss_wallet.api.ImportResult
import nz.eloque.foss_wallet.api.PassbookApi
import nz.eloque.foss_wallet.api.UpdateContent
import nz.eloque.foss_wallet.api.UpdateResult
import nz.eloque.foss_wallet.api.UpdateScheduler
import nz.eloque.foss_wallet.model.OriginalPass
import nz.eloque.foss_wallet.model.Pass
import nz.eloque.foss_wallet.model.PassGroup
import nz.eloque.foss_wallet.model.PassImages
import nz.eloque.foss_wallet.model.PassMetadata
import nz.eloque.foss_wallet.model.Tag
import nz.eloque.foss_wallet.model.toPng
import nz.eloque.foss_wallet.notifications.NotificationService
import nz.eloque.foss_wallet.parsing.PassParser
import nz.eloque.foss_wallet.persistence.loader.PassLoadResult
import nz.eloque.foss_wallet.persistence.loader.PassLoader
import nz.eloque.foss_wallet.persistence.localization.PassLocalizationRepository
import nz.eloque.foss_wallet.persistence.pass.PassRepository
import nz.eloque.foss_wallet.shortcut.ShortcutService
import org.json.JSONArray
import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito.clearInvocations
import org.mockito.Mockito.mock
import org.mockito.Mockito.mockingDetails
import org.mockito.stubbing.Answer
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import org.robolectric.annotation.GraphicsMode
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.time.Instant
import java.util.Collections
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [34])
@GraphicsMode(GraphicsMode.Mode.NATIVE)
class PassStoreReplacementTest {
    private val context = ApplicationProvider.getApplicationContext<Context>()
    private val prefs = context.getSharedPreferences("pass-store-replacement-test", Context.MODE_PRIVATE)
    private val settings = SettingsStore(prefs)
    private val workManager = mock(WorkManager::class.java)
    private val workRoot = File(context.filesDir, ".pass-replacements")
    private val addedAt = Instant.parse("2026-01-01T00:00:00Z")
    private val deviceId = UUID.fromString("00000000-0000-0000-0000-000000000001")
    private val notificationMessages = Collections.synchronizedList(mutableListOf<String?>())
    private val passIds = mutableListOf<String>()

    private lateinit var db: WalletDb
    private lateinit var passRepository: PassRepository
    private lateinit var localizationRepository: PassLocalizationRepository
    private lateinit var scheduler: UpdateScheduler
    private lateinit var notificationService: NotificationService

    @Before
    fun setUp() {
        prefs.edit { clear() }
        settings.enableSync(true)
        notificationMessages.clear()
        workRoot.deleteRecursively()
        notificationService =
            mock(
                NotificationService::class.java,
                Answer { invocation ->
                    if (invocation.method.name == "post") {
                        notificationMessages.add(invocation.arguments[0] as String?)
                    }
                    null
                },
            )
        db =
            Room
                .inMemoryDatabaseBuilder(context, WalletDb::class.java)
                .setDriver(AndroidSQLiteDriver())
                .build()
        passRepository = PassRepository(context, db.passDao())
        localizationRepository = PassLocalizationRepository(db.localizationDao())
        scheduler = UpdateScheduler(passRepository, settings) { workManager }
    }

    @After
    fun tearDown() {
        passIds.forEach { File(context.filesDir, it).deleteRecursively() }
        workRoot.deleteRecursively()
        db.close()
    }

    private fun store(
        api: PassbookApi = mock(PassbookApi::class.java),
        executor: TransactionalExecutor = immediateExecutor(),
    ): PassStore =
        PassStore(
            context,
            executor,
            notificationService,
            passRepository,
            localizationRepository,
            scheduler,
            mock(ShortcutService::class.java),
            api,
        )

    private fun immediateExecutor(): TransactionalExecutor =
        object : TransactionalExecutor {
            override suspend fun <T> runTransactionally(callable: suspend () -> T): T = callable()
        }

    private class FailingCommitExecutor(
        private val db: WalletDb,
    ) : TransactionalExecutor {
        override suspend fun <T> runTransactionally(callable: suspend () -> T): T =
            db.withWriteTransaction {
                callable()
                throw IOException("commit failed")
            }
    }

    private class CancellingExecutor(
        private val db: WalletDb,
    ) : TransactionalExecutor {
        val entered = CompletableDeferred<Unit>()

        override suspend fun <T> runTransactionally(callable: suspend () -> T): T =
            db.withWriteTransaction {
                callable()
                entered.complete(Unit)
                awaitCancellation()
            }
    }

    private class CommitThenCancelExecutor(
        private val db: WalletDb,
    ) : TransactionalExecutor {
        override suspend fun <T> runTransactionally(callable: suspend () -> T): T {
            db.withWriteTransaction {
                callable()
            }
            throw CancellationException("cancelled after commit")
        }
    }

    private fun api(result: () -> UpdateResult): PassbookApi =
        mock(
            PassbookApi::class.java,
            Answer { invocation ->
                if (invocation.method.name == "getUpdated") {
                    result()
                } else {
                    null
                }
            },
        )

    private fun blockingApi(
        entered: CountDownLatch,
        release: CountDownLatch,
        bytes: ByteArray,
    ): PassbookApi =
        mock(
            PassbookApi::class.java,
            Answer { invocation ->
                if (invocation.method.name == "getUpdated") {
                    entered.countDown()
                    check(release.await(5, TimeUnit.SECONDS)) { "timed out waiting for test barrier" }
                    UpdateResult.Success(UpdateContent.Downloaded(bytes))
                } else {
                    null
                }
            },
        )

    private fun enqueued() = mockingDetails(workManager).invocations.filter { it.method.name == "enqueueUniquePeriodicWork" }

    private fun canceled() = mockingDetails(workManager).invocations.filter { it.method.name == "cancelUniqueWork" }

    private fun assertNoFalseSideEffects() {
        assertTrue(notificationMessages.isEmpty())
        assertTrue(enqueued().isEmpty())
        assertTrue(canceled().isEmpty())
    }

    @Test
    fun `manual replacement preserves metadata attachments and removes old assets`() =
        runTest {
            val id = newPassId("manual")
            val serial = "serial-$id"
            val oldIcon = png(4)
            val oldLogo = png(5)
            val oldStrip = png(6)
            val oldDeLogo = png(7)
            val oldBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = null,
                    balance = "10",
                    images =
                        mapOf(
                            "icon.png" to oldIcon,
                            "logo.png" to oldLogo,
                            "strip.png" to oldStrip,
                            "de.lproj/logo.png" to oldDeLogo,
                        ),
                    localizations = mapOf("de" to "\"title\" = \"Alt\";"),
                )
            val loaded = load(oldBytes, id)
            val original = loaded.pass.pass
            passRepository.insert(original, loaded.images, loaded.originalPass)
            loaded.pass.localizations.forEach { localizationRepository.insert(it.copy(passId = id)) }
            val group = passRepository.insert(PassGroup())
            passRepository.associate(original, group)
            passRepository.archive(original)
            passRepository.setRegistered(original)
            val updatedAt = Instant.parse("2026-01-02T03:04:05Z")
            passRepository.setUpdatedAt(original, updatedAt)
            val tag = Tag("Travel", Color.Red)
            db.tagDao().insert(tag)
            passRepository.tag(original, tag)
            val attachment = "attachment bytes".toByteArray()
            passRepository.insertAttachment(original, "ticket.pdf", attachment)
            val passDirectory = File(context.filesDir, id)
            File(passDirectory, "notes/readme.txt").apply {
                parentFile?.mkdirs()
                writeText("keep")
            }
            val beforeMetadata = db.passDao().findById(id)!!.metadata

            val newIcon = png(8)
            val newLogo = png(9)
            val newFrLogo = png(10)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = null,
                    balance = "20",
                    images =
                        mapOf(
                            "icon.png" to newIcon,
                            "logo.png" to newLogo,
                            "fr.lproj/logo.png" to newFrLogo,
                        ),
                    localizations = mapOf("fr" to "\"title\" = \"Nouveau\";"),
                )
            val newLoaded = load(newBytes, id)

            assertEquals(ImportResult.Replaced, store().add(newLoaded))

            val stored = db.passDao().findById(id)!!
            assertEquals("20", balanceOf(stored.pass))
            assertEquals(addedAt, stored.pass.addedAt)
            assertEquals(deviceId, stored.pass.deviceId)
            assertEquals(beforeMetadata, stored.metadata)
            assertEquals(listOf(tag), stored.tags)
            assertArrayEquals(attachment, File(passDirectory, "attachments/ticket.pdf").readBytes())
            assertEquals("keep", File(passDirectory, "notes/readme.txt").readText())
            assertArrayEquals(newIcon, File(passDirectory, "icon.png").readBytes())
            assertArrayEquals(newLogo, File(passDirectory, "logo.png").readBytes())
            assertArrayEquals(newFrLogo, File(passDirectory, "fr.lproj/logo.png").readBytes())
            assertArrayEquals(newBytes, File(passDirectory, OriginalPass.FILE_PATH).readBytes())
            assertFalse(File(passDirectory, "strip.png").exists())
            assertFalse(File(passDirectory, "de.lproj").exists())
            val localizations = db.localizationDao().all().first()
            assertTrue(localizations.any { it.passId == id && it.lang() == "de" && it.text == "Alt" })
            assertTrue(localizations.any { it.passId == id && it.lang() == "fr" && it.text == "Nouveau" })
            assertWorkRootEmpty()
        }

    @Test
    fun `commit failure rolls back files and preserves metadata without side effects`() =
        runTest {
            val id = newPassId("commit-failure")
            val serial = "serial-$id"
            val old = insertPreparedPass(id, serial, "https://example.test")
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images =
                        mapOf(
                            "icon.png" to png(8),
                            "fr.lproj/logo.png" to png(9),
                        ),
                    localizations = mapOf("fr" to "\"title\" = \"Nouveau\";"),
                )
            clearInvocations(workManager)
            notificationMessages.clear()

            val result = store(api { UpdateResult.Success(UpdateContent.Downloaded(newBytes)) }, FailingCommitExecutor(db)).update(old.pass)

            assertTrue(result is UpdateResult.Failed)
            assertTrue((result as UpdateResult.Failed).reason.let { it is FailureReason.Exception && it.exception is IOException })
            assertStoredOldState(id, old)
            assertNoFalseSideEffects()
            assertWorkRootEmpty()
        }

    @Test
    fun `cancellation during transaction rolls back files and database row`() =
        runBlocking {
            val id = newPassId("cancelled")
            val serial = "serial-$id"
            val old = insertPreparedPass(id, serial, "https://example.test")
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images =
                        mapOf(
                            "icon.png" to png(8),
                            "fr.lproj/logo.png" to png(9),
                        ),
                    localizations = mapOf("fr" to "\"title\" = \"Nouveau\";"),
                )
            val executor = CancellingExecutor(db)
            clearInvocations(workManager)
            notificationMessages.clear()

            val update =
                async(Dispatchers.IO) {
                    store(api { UpdateResult.Success(UpdateContent.Downloaded(newBytes)) }, executor).update(old.pass)
                }
            withTimeout(5_000) { executor.entered.await() }
            update.cancelAndJoin()
            val failure = runCatching { update.await() }.exceptionOrNull()

            assertTrue(failure is CancellationException)
            assertStoredOldState(id, old)
            assertNoFalseSideEffects()
            assertWorkRootEmpty()
        }

    @Test
    fun `cancellation after committed update keeps new files`() =
        runTest {
            val id = newPassId("commit-then-cancel-update")
            val serial = "serial-$id"
            val old = insertPreparedPass(id, serial, "https://example.test")
            val newIcon = png(8)
            val newFrLogo = png(9)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images =
                        mapOf(
                            "icon.png" to newIcon,
                            "fr.lproj/logo.png" to newFrLogo,
                        ),
                    localizations = mapOf("fr" to "\"title\" = \"Nouveau\";"),
                )
            clearInvocations(workManager)
            notificationMessages.clear()

            val failure =
                runCatching {
                    store(api { UpdateResult.Success(UpdateContent.Downloaded(newBytes)) }, CommitThenCancelExecutor(db)).update(old.pass)
                }.exceptionOrNull()

            assertTrue(failure is CancellationException)
            val stored = db.passDao().findById(id)!!
            assertEquals("20", balanceOf(stored.pass))
            assertTrue(stored.metadata.updatedAt != null && stored.metadata.updatedAt != old.metadata.updatedAt)
            val directory = File(context.filesDir, id)
            assertArrayEquals(newIcon, File(directory, "icon.png").readBytes())
            assertArrayEquals(newFrLogo, File(directory, "fr.lproj/logo.png").readBytes())
            assertArrayEquals(newBytes, File(directory, OriginalPass.FILE_PATH).readBytes())
            assertFalse(File(directory, "logo.png").exists())
            assertFalse(File(directory, "strip.png").exists())
            assertFalse(File(directory, "de.lproj").exists())
            assertArrayEquals(old.attachment, File(directory, "attachments/ticket.pdf").readBytes())
            assertTrue(existsLocalization(id, "de", "Alt"))
            assertTrue(existsLocalization(id, "fr", "Nouveau"))
            assertNoFalseSideEffects()
            assertWorkRootEmpty()
        }

    @Test
    fun `cancellation after committed same-pass update keeps new images and original`() =
        runTest {
            val id = newPassId("same-pass-update")
            val serial = "serial-$id"
            val old = insertPreparedPass(id, serial, "https://example.test")
            val futureUpdatedAt = Instant.parse("2030-01-01T00:00:00Z")
            passRepository.setUpdatedAt(old.pass, futureUpdatedAt)
            val directory = File(context.filesDir, id)
            val oldOriginal = File(directory, OriginalPass.FILE_PATH).readBytes()
            val newIcon = png(9)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "10",
                    images =
                        mapOf(
                            "icon.png" to newIcon,
                            "logo.png" to old.logo,
                            "strip.png" to old.strip,
                            "de.lproj/logo.png" to old.deLogo,
                        ),
                    localizations = mapOf("de" to "\"title\" = \"Alt\";"),
                )
            val newLoaded = load(newBytes, id)
            assertEquals(old.pass, newLoaded.pass.pass)
            assertFalse(oldOriginal.contentEquals(newBytes))
            clearInvocations(workManager)
            notificationMessages.clear()

            val failure =
                runCatching {
                    store(api { UpdateResult.Success(UpdateContent.Downloaded(newBytes)) }, CommitThenCancelExecutor(db)).update(old.pass)
                }.exceptionOrNull()

            assertTrue(failure is CancellationException)
            val stored = db.passDao().findById(id)!!
            assertEquals(old.pass, stored.pass)
            assertEquals(futureUpdatedAt.plusMillis(1), stored.metadata.updatedAt)
            assertArrayEquals(newIcon, File(directory, "icon.png").readBytes())
            assertArrayEquals(newBytes, File(directory, OriginalPass.FILE_PATH).readBytes())
            assertNoFalseSideEffects()
            assertWorkRootEmpty()
        }

    @Test
    fun `precommit swap failure for identical pass row rolls back files`() =
        runTest {
            val id = newPassId("identical-precommit")
            val serial = "serial-$id"
            val old = insertPreparedPass(id, serial, "https://example.test")
            val newIcon = png(9)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "10",
                    images =
                        mapOf(
                            "icon.png" to newIcon,
                            "logo.png" to old.logo,
                            "strip.png" to old.strip,
                            "de.lproj/logo.png" to old.deLogo,
                        ),
                    localizations = mapOf("de" to "\"title\" = \"Alt\";"),
                )
            val newLoaded = load(newBytes, id)
            assertEquals(old.pass, newLoaded.pass.pass)
            assertFalse(old.originalBytes.contentEquals(newBytes))
            val operations =
                object : PassFileOperations() {
                    private var applyMoves = 0

                    override fun move(
                        source: File,
                        target: File,
                    ) {
                        if (!isBackupSource(source)) {
                            applyMoves++
                            if (applyMoves == 3) throw IOException("swap failed")
                        }
                        super.move(source, target)
                    }
                }
            passRepository.fileReplacementFactory = { passId -> PassFileReplacement(context, passId, operations) }
            clearInvocations(workManager)
            notificationMessages.clear()

            val failure = runCatching { store().add(newLoaded) }.exceptionOrNull()

            assertTrue(failure is IOException)
            assertStoredOldState(id, old)
            assertNoFalseSideEffects()
            assertWorkRootEmpty()
        }

    @Test
    fun `cancellation after committed manual replacement keeps new files`() =
        runTest {
            val id = newPassId("commit-then-cancel-manual")
            val serial = "serial-$id"
            val old = insertBasePass(id, serial, "https://example.test")
            val newIcon = png(8)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images = mapOf("icon.png" to newIcon),
                )
            val newLoaded = load(newBytes, id)
            clearInvocations(workManager)
            notificationMessages.clear()

            val failure =
                runCatching {
                    store(executor = CommitThenCancelExecutor(db)).add(newLoaded)
                }.exceptionOrNull()

            assertTrue(failure is CancellationException)
            val stored = db.passDao().findById(id)!!
            assertEquals("20", balanceOf(stored.pass))
            val directory = File(context.filesDir, id)
            assertArrayEquals(newIcon, File(directory, "icon.png").readBytes())
            assertArrayEquals(newBytes, File(directory, OriginalPass.FILE_PATH).readBytes())
            assertFalse(File(directory, "logo.png").exists())
            assertFalse(File(directory, "strip.png").exists())
            assertFalse(File(directory, "de.lproj").exists())
            assertNoFalseSideEffects()
            assertWorkRootEmpty()
        }

    @Test
    fun `delete waits for failed update rollback and removes restored files`() =
        runBlocking {
            val id = newPassId("delete-interleaving")
            val serial = "serial-$id"
            val old = insertPreparedPass(id, serial, "https://example.test")
            val rollbackStarted = CountDownLatch(1)
            val releaseRollback = CountDownLatch(1)
            val operations =
                object : PassFileOperations() {
                    override fun move(
                        source: File,
                        target: File,
                    ) {
                        if (isBackupSource(source)) {
                            rollbackStarted.countDown()
                            check(releaseRollback.await(5, TimeUnit.SECONDS)) { "timed out waiting for rollback" }
                        }
                        super.move(source, target)
                    }
                }
            passRepository.fileReplacementFactory = { passId -> PassFileReplacement(context, passId, operations) }
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images = mapOf("icon.png" to png(8)),
                )
            clearInvocations(workManager)
            notificationMessages.clear()
            val update =
                async(Dispatchers.IO) {
                    store(api { UpdateResult.Success(UpdateContent.Downloaded(newBytes)) }, FailingCommitExecutor(db)).update(old.pass)
                }
            try {
                assertTrue(rollbackStarted.await(5, TimeUnit.SECONDS))
                val delete = async(Dispatchers.IO) { passRepository.delete(old.pass) }
                assertNull(withTimeoutOrNull(200) { delete.join() })
                releaseRollback.countDown()

                val result = update.await()
                delete.await()
                assertTrue(result is UpdateResult.Failed)
                assertNull(db.passDao().findById(id))
                assertFalse(File(context.filesDir, id).exists())
                assertNoFalseSideEffects()
                assertWorkRootEmpty()
            } finally {
                releaseRollback.countDown()
                update.cancel()
            }
        }

    @Test
    fun `delete and same-id import serialize under the pass lock`() =
        runBlocking {
            val id = newPassId("delete-import")
            val serial = "serial-$id"
            val old = insertBasePass(id, serial, "https://example.test")
            val replacement = old.pass.copy(description = "Replacement", deviceId = UUID.randomUUID())
            val replacementImages = PassImages(mapOf("icon" to "replacement icon".toByteArray()))
            val replacementOriginal = "replacement original".toByteArray()
            val directory = File(context.filesDir, id)
            val lock = passFileLock(id)
            lock.lock()
            var releaseByTest = false
            try {
                withTimeout(5_000) {
                    val importJob =
                        async(start = CoroutineStart.UNDISPATCHED) {
                            passRepository.insert(replacement, replacementImages, OriginalPass(replacementOriginal))
                        }
                    val deleteJob =
                        async(start = CoroutineStart.UNDISPATCHED) {
                            passRepository.delete(old.pass)
                        }
                    lock.unlock()
                    releaseByTest = true
                    importJob.await()
                    deleteJob.await()
                }
            } finally {
                if (!releaseByTest) lock.unlock()
            }

            assertNull(db.passDao().findById(id))
            assertFalse(directory.exists())
            assertWorkRootEmpty()
        }

    @Test
    fun `partial swap failure during update restores old state and reports failure`() =
        runTest {
            val id = newPassId("partial-update")
            val serial = "serial-$id"
            val old = insertPreparedPass(id, serial, "https://example.test")
            val operations =
                object : PassFileOperations() {
                    private var moves = 0

                    override fun move(
                        source: File,
                        target: File,
                    ) {
                        moves++
                        if (moves == 2) throw IOException("swap failed")
                        super.move(source, target)
                    }
                }
            passRepository.fileReplacementFactory = { passId -> PassFileReplacement(context, passId, operations) }
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images =
                        mapOf(
                            "icon.png" to png(8),
                            "fr.lproj/logo.png" to png(9),
                        ),
                    localizations = mapOf("fr" to "\"title\" = \"Nouveau\";"),
                )
            clearInvocations(workManager)
            notificationMessages.clear()

            val result = store(api { UpdateResult.Success(UpdateContent.Downloaded(newBytes)) }).update(old.pass)

            assertTrue(result is UpdateResult.Failed)
            assertTrue((result as UpdateResult.Failed).reason.let { it is FailureReason.Exception && it.exception is IOException })
            assertStoredOldState(id, old)
            assertNoFalseSideEffects()
            assertWorkRootEmpty()
        }

    @Test
    fun `stage failure leaves stored pass and files unchanged`() =
        runTest {
            val id = newPassId("stage-repository")
            val serial = "serial-$id"
            val old = insertBasePass(id, serial, "https://example.test")
            val operations =
                object : PassFileOperations() {
                    override fun writeBytes(
                        file: File,
                        bytes: ByteArray,
                    ) {
                        if (file.name == OriginalPass.FILE_PATH) throw IOException("stage failed")
                        super.writeBytes(file, bytes)
                    }
                }
            passRepository.fileReplacementFactory = { passId -> PassFileReplacement(context, passId, operations) }
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images = mapOf("icon.png" to png(8)),
                )
            val newLoaded = load(newBytes, id)

            val error =
                runCatching {
                    passRepository.insert(newLoaded.pass.pass, newLoaded.images, newLoaded.originalPass)
                }.exceptionOrNull()

            assertTrue(error is IOException)
            assertBaseState(id, old)
            assertWorkRootEmpty()
        }

    @Test
    fun `stale update after replacement does not restore old files`() =
        runBlocking {
            val id = newPassId("stale-replaced")
            val serial = "serial-$id"
            val old = insertBasePass(id, serial, "https://example.test")
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images = mapOf("icon.png" to png(8)),
                )
            clearInvocations(workManager)
            notificationMessages.clear()
            val update =
                async(Dispatchers.IO) {
                    store(blockingApi(entered, release, newBytes)).update(old.pass)
                }
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS))
                val replacement = old.pass.copy(description = "Replacement", deviceId = UUID.randomUUID())
                val replacementIcon = "replacement icon".toByteArray()
                val replacementOriginal = "replacement original".toByteArray()
                passRepository.insert(
                    replacement,
                    PassImages(mapOf("icon" to replacementIcon)),
                    OriginalPass(replacementOriginal),
                )
                release.countDown()

                assertEquals(UpdateResult.NotUpdated, update.await())
                val directory = File(context.filesDir, id)
                assertEquals(replacement, db.passDao().findById(id)!!.pass)
                assertArrayEquals(replacementIcon, File(directory, "icon.png").readBytes())
                assertArrayEquals(replacementOriginal, File(directory, OriginalPass.FILE_PATH).readBytes())
                assertFalse(File(directory, "logo.png").exists())
                assertNoFalseSideEffects()
                assertWorkRootEmpty()
            } finally {
                release.countDown()
            }
        }

    @Test
    fun `update for deleted pass does not recreate files`() =
        runBlocking {
            val id = newPassId("stale-deleted")
            val serial = "serial-$id"
            val old = insertBasePass(id, serial, "https://example.test")
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images = mapOf("icon.png" to png(8)),
                )
            clearInvocations(workManager)
            notificationMessages.clear()
            val passDirectory = File(context.filesDir, id)
            val update =
                async(Dispatchers.IO) {
                    store(blockingApi(entered, release, newBytes)).update(old.pass)
                }
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS))
                passRepository.delete(old.pass)
                release.countDown()

                assertEquals(UpdateResult.NotUpdated, update.await())
                assertNull(db.passDao().findById(id))
                assertFalse(passDirectory.exists())
                assertNoFalseSideEffects()
                assertWorkRootEmpty()
            } finally {
                release.countDown()
            }
        }

    @Test
    fun `observer sees updated files when the database emits the new pass`() =
        runBlocking {
            val id = newPassId("observer")
            val serial = "serial-$id"
            val old = insertBasePass(id, serial, "https://example.test")
            val newIcon = png(8)
            val newBytes =
                pkpass(
                    serial = serial,
                    serviceUrl = "https://example.test",
                    balance = "20",
                    images = mapOf("icon.png" to newIcon),
                )
            val directory = File(context.filesDir, id)
            val initialSeen = CompletableDeferred<Unit>()
            val observedIcon =
                async(Dispatchers.IO) {
                    passRepository
                        .flowById(id)
                        .onEach { if (!initialSeen.isCompleted) initialSeen.complete(Unit) }
                        .drop(1)
                        .map { File(directory, "icon.png").readBytes() }
                        .first()
                }
            withTimeout(5_000) { initialSeen.await() }

            val result = store(api { UpdateResult.Success(UpdateContent.Downloaded(newBytes)) }).update(old.pass)
            val iconAtEmission = withTimeout(5_000) { observedIcon.await() }

            assertTrue(result is UpdateResult.Success)
            assertArrayEquals(newIcon, iconAtEmission)
            assertArrayEquals(newBytes, File(directory, OriginalPass.FILE_PATH).readBytes())
            assertWorkRootEmpty()
        }

    private data class PreparedOldPass(
        val pass: Pass,
        val originalBytes: ByteArray,
        val icon: ByteArray,
        val logo: ByteArray,
        val strip: ByteArray,
        val deLogo: ByteArray,
        val metadata: PassMetadata,
        val tag: Tag,
        val attachment: ByteArray,
    )

    private suspend fun insertPreparedPass(
        id: String,
        serial: String,
        serviceUrl: String,
    ): PreparedOldPass {
        val old =
            insertBasePass(
                id,
                serial,
                serviceUrl,
                images =
                    mapOf(
                        "icon.png" to png(4),
                        "logo.png" to png(5),
                        "strip.png" to png(6),
                        "de.lproj/logo.png" to png(7),
                    ),
                localizations = mapOf("de" to "\"title\" = \"Alt\";"),
            )
        val group = passRepository.insert(PassGroup())
        passRepository.associate(old.pass, group)
        passRepository.archive(old.pass)
        passRepository.setRegistered(old.pass)
        passRepository.setUpdatedAt(old.pass, Instant.parse("2026-01-02T03:04:05Z"))
        val tag = Tag("Travel", Color.Red)
        db.tagDao().insert(tag)
        passRepository.tag(old.pass, tag)
        val attachment = "attachment bytes".toByteArray()
        passRepository.insertAttachment(old.pass, "ticket.pdf", attachment)
        File(File(context.filesDir, id), "notes/readme.txt").apply {
            parentFile?.mkdirs()
            writeText("keep")
        }
        val metadata = db.passDao().findById(id)!!.metadata
        return PreparedOldPass(
            old.pass,
            old.originalBytes,
            old.icon,
            old.logo,
            old.strip,
            old.deLogo,
            metadata,
            tag,
            attachment,
        )
    }

    private data class InsertedPass(
        val pass: Pass,
        val originalBytes: ByteArray,
        val icon: ByteArray,
        val logo: ByteArray,
        val strip: ByteArray,
        val deLogo: ByteArray,
    )

    private suspend fun insertBasePass(
        id: String,
        serial: String,
        serviceUrl: String,
        images: Map<String, ByteArray> =
            mapOf(
                "icon.png" to png(4),
                "logo.png" to png(5),
                "strip.png" to png(6),
                "de.lproj/logo.png" to png(7),
            ),
        localizations: Map<String, String> = mapOf("de" to "\"title\" = \"Alt\";"),
    ): InsertedPass {
        val oldBytes =
            pkpass(
                serial = serial,
                serviceUrl = serviceUrl,
                balance = "10",
                images = images,
                localizations = localizations,
            )
        val loaded = load(oldBytes, id)
        passRepository.insert(loaded.pass.pass, loaded.images, loaded.originalPass)
        loaded.pass.localizations.forEach { localizationRepository.insert(it.copy(passId = id)) }
        val directory = File(context.filesDir, id)
        return InsertedPass(
            loaded.pass.pass,
            oldBytes,
            File(directory, "icon.png").readBytes(),
            File(directory, "logo.png").readBytes(),
            File(directory, "strip.png").readBytes(),
            File(directory, "de.lproj/logo.png").readBytes(),
        )
    }

    private suspend fun assertStoredOldState(
        id: String,
        old: PreparedOldPass,
    ) {
        assertEquals(old.pass, db.passDao().findById(id)!!.pass)
        assertEquals(old.metadata, db.passDao().findById(id)!!.metadata)
        assertEquals(listOf(old.tag), db.passDao().findById(id)!!.tags)
        val directory = File(context.filesDir, id)
        assertArrayEquals(old.icon, File(directory, "icon.png").readBytes())
        assertArrayEquals(old.logo, File(directory, "logo.png").readBytes())
        assertArrayEquals(old.strip, File(directory, "strip.png").readBytes())
        assertArrayEquals(old.deLogo, File(directory, "de.lproj/logo.png").readBytes())
        assertArrayEquals(old.originalBytes, File(directory, OriginalPass.FILE_PATH).readBytes())
        assertArrayEquals(old.attachment, File(directory, "attachments/ticket.pdf").readBytes())
        assertEquals("keep", File(directory, "notes/readme.txt").readText())
        assertFalse(File(directory, "fr.lproj").exists())
        val localizations = db.localizationDao().all().first()
        assertTrue(localizations.any { it.passId == id && it.lang() == "de" && it.text == "Alt" })
        assertFalse(localizations.any { it.passId == id && it.lang() == "fr" })
    }

    private suspend fun existsLocalization(
        id: String,
        language: String,
        text: String,
    ): Boolean {
        val localizations = db.localizationDao().all().first()
        return localizations.any { it.passId == id && it.lang() == language && it.text == text }
    }

    private suspend fun assertBaseState(
        id: String,
        old: InsertedPass,
    ) {
        assertEquals(old.pass, db.passDao().findById(id)!!.pass)
        val directory = File(context.filesDir, id)
        assertArrayEquals(old.icon, File(directory, "icon.png").readBytes())
        assertArrayEquals(old.logo, File(directory, "logo.png").readBytes())
        assertArrayEquals(old.strip, File(directory, "strip.png").readBytes())
        assertArrayEquals(old.deLogo, File(directory, "de.lproj/logo.png").readBytes())
        assertArrayEquals(old.originalBytes, File(directory, OriginalPass.FILE_PATH).readBytes())
        assertFalse(File(directory, "fr.lproj").exists())
    }

    private fun newPassId(label: String): String = "pass-store-replacement-$label-${passIds.size}".also { passIds += it }

    private fun isBackupSource(source: File): Boolean = source.path.contains("${File.separator}backup${File.separator}")

    private fun pkpass(
        serial: String,
        serviceUrl: String?,
        balance: String,
        images: Map<String, ByteArray> = emptyMap(),
        localizations: Map<String, String> = emptyMap(),
    ): ByteArray {
        val field =
            JSONObject()
                .put("key", "balance")
                .put("label", "Balance")
                .put("value", balance)
                .put("changeMessage", "Balance changed")
        val passJson =
            JSONObject()
                .put("formatVersion", 1)
                .put("description", "Example")
                .put("organizationName", "Org")
                .put("serialNumber", serial)
                .put("eventTicket", JSONObject().put("primaryFields", JSONArray().put(field)))
        if (serviceUrl != null) {
            passJson
                .put("webServiceURL", serviceUrl)
                .put("authenticationToken", "token")
                .put("passTypeIdentifier", "pass.type")
        }
        val bytes = ByteArrayOutputStream()
        ZipOutputStream(bytes).use { zip ->
            fun put(
                name: String,
                content: ByteArray,
            ) {
                zip.putNextEntry(ZipEntry(name))
                zip.write(content)
                zip.closeEntry()
            }
            put("pass.json", passJson.toString().toByteArray())
            images.forEach { (name, content) -> put(name, content) }
            localizations.forEach { (language, strings) -> put("$language.lproj/pass.strings", strings.toByteArray()) }
        }
        return bytes.toByteArray()
    }

    private fun load(
        bytes: ByteArray,
        id: String,
    ): PassLoadResult =
        PassLoader(PassParser()).load(
            bytes = bytes,
            resultingId = id,
            addedAt = addedAt,
            deviceId = deviceId,
        )

    private fun png(size: Int): ByteArray = createBitmap(size, size).toPng()

    private fun balanceOf(pass: Pass): String =
        pass
            .primaryFields
            .first()
            .content
            .prettyPrint()

    private fun assertWorkRootEmpty() {
        assertFalse(workRoot.exists())
    }
}
