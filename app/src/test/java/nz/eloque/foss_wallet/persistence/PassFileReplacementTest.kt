package nz.eloque.foss_wallet.persistence

import android.content.Context
import androidx.test.core.app.ApplicationProvider
import nz.eloque.foss_wallet.model.OriginalPass
import nz.eloque.foss_wallet.model.PassImages
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import java.io.File
import java.io.IOException
import java.nio.file.AtomicMoveNotSupportedException

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [34])
class PassFileReplacementTest {
    private val context = ApplicationProvider.getApplicationContext<Context>()
    private val workRoot = File(context.filesDir, ".pass-replacements")
    private val passIds = mutableListOf<String>()

    @Before
    fun setUp() {
        workRoot.deleteRecursively()
    }

    @After
    fun tearDown() {
        passIds.forEach { File(context.filesDir, it).deleteRecursively() }
        workRoot.deleteRecursively()
    }

    @Test
    fun `stage failure leaves live files untouched and cleans staging`() {
        val id = newPassId("stage")
        val old = createExistingPass(id)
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
        val replacement = PassFileReplacement(context, id, operations)

        val error =
            runCatching {
                replacement.stage(newImages(), OriginalPass("new original".toByteArray()))
                replacement.apply()
            }.exceptionOrNull()
        assertTrue(error is IOException)
        replacement.rollback()

        assertFiles(id, old)
        assertWorkRootEmpty()
    }

    @Test
    fun `partial swap failure restores only touched files byte for byte`() {
        val id = newPassId("partial")
        val old = createExistingPass(id)
        val restoreTargets = mutableListOf<String>()
        val operations =
            object : PassFileOperations() {
                private var applyMoves = 0

                override fun move(
                    source: File,
                    target: File,
                ) {
                    if (isBackupSource(source)) {
                        restoreTargets += target.relativeTo(File(context.filesDir, id)).path
                    } else {
                        applyMoves++
                        if (applyMoves == 2) throw IOException("swap failed")
                    }
                    super.move(source, target)
                }
            }
        val replacement = PassFileReplacement(context, id, operations)

        val error =
            runCatching {
                replacement.stage(newImages(), OriginalPass("new original".toByteArray()))
                replacement.apply()
            }.exceptionOrNull()
        assertTrue(error is IOException)
        replacement.rollback()

        assertFiles(id, old)
        assertArrayEquals(old.getValue("icon.png"), File(File(context.filesDir, id), "icon.png").readBytes())
        assertFalse(File(File(context.filesDir, id), "fr.lproj/logo.png").exists())
        assertEquals(setOf("de.lproj/logo.png", "strip.png"), restoreTargets.toSet())
        assertWorkRootEmpty()
    }

    @Test
    fun `partial failed restoration keeps failed backup and retries atomically`() {
        val id = newPassId("restore")
        val old = createExistingPass(id)
        var restoreFailure = true
        val operations =
            object : PassFileOperations() {
                private var applyMoves = 0

                override fun move(
                    source: File,
                    target: File,
                ) {
                    if (isBackupSource(source)) {
                        if (restoreFailure && target.name == "strip.png") throw IOException("restore failed")
                    } else {
                        applyMoves++
                        if (applyMoves == 2) throw IOException("swap failed")
                    }
                    super.move(source, target)
                }
            }
        val replacement = PassFileReplacement(context, id, operations)

        val error =
            runCatching {
                replacement.stage(newImages(), OriginalPass("new original".toByteArray()))
                replacement.apply()
            }.exceptionOrNull()
        assertTrue(error is IOException)
        replacement.rollback()

        val directory = File(context.filesDir, id)
        assertArrayEquals(old.getValue("de.lproj/logo.png"), File(directory, "de.lproj/logo.png").readBytes())
        assertArrayEquals(old.getValue("icon.png"), File(directory, "icon.png").readBytes())
        assertFalse(File(directory, "fr.lproj/logo.png").exists())
        val failedBackup = workRoot.walkTopDown().firstOrNull { it.isFile && it.name == "strip.png" && it.parentFile?.name == "backup" }
        assertTrue(failedBackup != null && failedBackup.readBytes().contentEquals(old.getValue("strip.png")))

        restoreFailure = false
        replacement.rollback()
        assertFiles(id, old)
        assertWorkRootEmpty()
    }

    @Test
    fun `unsupported atomic move unwinds earlier moves and keeps original`() {
        val id = newPassId("atomic-unsupported")
        val old = createExistingPass(id)
        val operations =
            object : PassFileOperations() {
                override fun move(
                    source: File,
                    target: File,
                ) {
                    if (target.name == OriginalPass.FILE_PATH) {
                        throw AtomicMoveNotSupportedException(source.path, target.path, "atomic move unsupported")
                    }
                    super.move(source, target)
                }
            }
        val replacement = PassFileReplacement(context, id, operations)

        val error =
            runCatching {
                replacement.stage(newImages(), OriginalPass("new original".toByteArray()))
                replacement.apply()
            }.exceptionOrNull()
        assertTrue(error is AtomicMoveNotSupportedException)
        replacement.rollback()

        val directory = File(context.filesDir, id)
        assertArrayEquals(old.getValue(OriginalPass.FILE_PATH), File(directory, OriginalPass.FILE_PATH).readBytes())
        assertFiles(id, old)
        assertFalse(File(directory, "fr.lproj/logo.png").exists())
        assertWorkRootEmpty()
    }

    @Test
    fun `directory listing failure leaves live files untouched`() {
        val id = newPassId("listing")
        val old = createExistingPass(id)
        val operations =
            object : PassFileOperations() {
                override fun listFiles(directory: File): List<File> {
                    if (directory.name == id) throw IOException("list failed")
                    return super.listFiles(directory)
                }
            }
        val replacement = PassFileReplacement(context, id, operations)

        val error =
            runCatching {
                replacement.stage(newImages(), OriginalPass("new original".toByteArray()))
            }.exceptionOrNull()
        assertTrue(error is IOException)
        replacement.rollback()

        assertFiles(id, old)
        assertWorkRootEmpty()
    }

    @Test
    fun `commit removes old managed assets and preserves unrelated files`() {
        val id = newPassId("commit")
        val old = createExistingPass(id)
        val replacement = PassFileReplacement(context, id)
        replacement.stage(newImages(), OriginalPass("new original".toByteArray()))
        replacement.apply()
        replacement.commit()

        val directory = File(context.filesDir, id)
        assertArrayEquals(newImages().images.getValue("logo"), File(directory, "logo.png").readBytes())
        assertArrayEquals(newImages().localized.getValue("fr").getValue("logo"), File(directory, "fr.lproj/logo.png").readBytes())
        assertArrayEquals("new original".toByteArray(), File(directory, OriginalPass.FILE_PATH).readBytes())
        assertFalse(File(directory, "strip.png").exists())
        assertFalse(File(directory, "de.lproj/logo.png").exists())
        assertArrayEquals("localized unrelated".toByteArray(), File(directory, "de.lproj/notes.txt").readBytes())
        assertArrayEquals(old.getValue("attachments/ticket.pdf"), File(directory, "attachments/ticket.pdf").readBytes())
        assertArrayEquals(old.getValue("notes/readme.txt"), File(directory, "notes/readme.txt").readBytes())
        assertWorkRootEmpty()
    }

    private fun newPassId(label: String): String = "pass-file-replacement-$label-${passIds.size}".also { passIds += it }

    private fun isBackupSource(source: File): Boolean = source.path.contains("${File.separator}backup${File.separator}")

    private fun createExistingPass(id: String): Map<String, ByteArray> {
        val files =
            linkedMapOf(
                "icon.png" to "old icon".toByteArray(),
                "logo.png" to "old logo".toByteArray(),
                "strip.png" to "old strip".toByteArray(),
                "de.lproj/logo.png" to "old german logo".toByteArray(),
                OriginalPass.FILE_PATH to "old original".toByteArray(),
                "attachments/ticket.pdf" to "attachment".toByteArray(),
                "notes/readme.txt" to "unrelated".toByteArray(),
                "de.lproj/notes.txt" to "localized unrelated".toByteArray(),
            )
        val directory = File(context.filesDir, id)
        files.forEach { (relativePath, bytes) ->
            File(directory, relativePath).apply {
                parentFile?.mkdirs()
                writeBytes(bytes)
            }
        }
        return files
    }

    private fun newImages(): PassImages =
        PassImages(
            images =
                mapOf(
                    "icon" to "new icon".toByteArray(),
                    "logo" to "new logo".toByteArray(),
                ),
            localized =
                mapOf(
                    "fr" to mapOf("logo" to "new french logo".toByteArray()),
                ),
        )

    private fun assertFiles(
        id: String,
        expected: Map<String, ByteArray>,
    ) {
        val directory = File(context.filesDir, id)
        expected.forEach { (relativePath, bytes) ->
            val file = File(directory, relativePath)
            assertTrue("missing $relativePath", file.isFile)
            assertArrayEquals(relativePath, bytes, file.readBytes())
        }
        val actual =
            directory
                .walkTopDown()
                .filter { it.isFile }
                .map { it.relativeTo(directory).path }
                .toSet()
        assertEquals(setOf(*expected.keys.toTypedArray()), actual)
    }

    private fun assertWorkRootEmpty() {
        assertFalse(workRoot.exists())
    }
}
