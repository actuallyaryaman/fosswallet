package nz.eloque.foss_wallet.persistence

import android.content.Context
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import nz.eloque.foss_wallet.model.IMAGE_NAMES
import nz.eloque.foss_wallet.model.OriginalPass
import nz.eloque.foss_wallet.model.PassImages
import java.io.File
import java.io.IOException
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.UUID

private const val WORK_DIRECTORY = ".pass-replacements"
private const val STAGED_DIRECTORY = "staged"
private const val BACKUP_DIRECTORY = "backup"
private const val LPROJ = ".lproj"
private const val LOCK_STRIPES = 64

private val passFileLocks = Array(LOCK_STRIPES) { Mutex() }

internal fun passFileLock(passId: String): Mutex = passFileLocks[(passId.hashCode() and Int.MAX_VALUE) % passFileLocks.size]

internal suspend fun <T> withPassFileLock(
    passId: String,
    block: suspend () -> T,
): T = passFileLock(passId).withLock { block() }

internal open class PassFileOperations {
    open fun exists(file: File): Boolean = file.exists()

    open fun ensureDirectory(directory: File) {
        if (!directory.isDirectory && !directory.mkdirs() && !directory.isDirectory) {
            throw IOException("Could not create directory")
        }
    }

    open fun writeBytes(
        file: File,
        bytes: ByteArray,
    ) {
        file.parentFile?.let(::ensureDirectory)
        file.writeBytes(bytes)
    }

    open fun copy(
        source: File,
        target: File,
    ) {
        target.parentFile?.let(::ensureDirectory)
        Files.copy(source.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING)
    }

    open fun move(
        source: File,
        target: File,
    ) {
        target.parentFile?.let(::ensureDirectory)
        Files.move(
            source.toPath(),
            target.toPath(),
            StandardCopyOption.ATOMIC_MOVE,
            StandardCopyOption.REPLACE_EXISTING,
        )
    }

    open fun delete(file: File) {
        if (exists(file) && !file.delete() && exists(file)) {
            throw IOException("Could not delete file")
        }
    }

    open fun deleteRecursively(file: File) {
        if (exists(file) && !file.deleteRecursively() && exists(file)) {
            throw IOException("Could not delete directory")
        }
    }

    open fun listFiles(directory: File): List<File> {
        if (!exists(directory)) return emptyList()
        if (!directory.isDirectory) throw IOException("Expected a directory")
        return directory.listFiles()?.toList() ?: throw IOException("Could not list directory")
    }
}

/**
 * Stages one pass's managed files and swaps them into place.
 * Call [commit] only after the database transaction succeeds, or [rollback] on any failure.
 */
internal class PassFileReplacement(
    context: Context,
    passId: String,
    private val operations: PassFileOperations = PassFileOperations(),
) {
    private val passDirectory = File(context.filesDir, passId)
    private val workRoot = File(context.filesDir, WORK_DIRECTORY)
    private val operationDirectory = File(workRoot, UUID.randomUUID().toString())
    private val stagedDirectory = File(operationDirectory, STAGED_DIRECTORY)
    private val backupDirectory = File(operationDirectory, BACKUP_DIRECTORY)
    private var oldFiles: Set<String> = emptySet()
    private var newFiles: Set<String> = emptySet()
    private val touchedOldFiles = mutableSetOf<String>()
    private val installedNewFiles = mutableSetOf<String>()
    private val restoredOldFiles = mutableSetOf<String>()
    private val removedNewFiles = mutableSetOf<String>()
    private val createdDirectories = mutableListOf<File>()
    private var createdPassDirectory = false
    private var liveTouched = false
    private var committed = false
    private var rollbackComplete = false

    fun stage(
        images: PassImages,
        originalPass: OriginalPass?,
    ) {
        check(!liveTouched && !committed && !rollbackComplete)
        operations.ensureDirectory(stagedDirectory)
        val staged = linkedMapOf<String, ByteArray>()
        staged.putAll(images.managedFiles())
        originalPass?.let { staged[OriginalPass.FILE_PATH] = it.bytes }
        newFiles = staged.keys
        staged.toSortedMap().forEach { (relativePath, bytes) ->
            operations.writeBytes(File(stagedDirectory, relativePath), bytes)
        }
        oldFiles = collectManagedFiles(includeOriginal = originalPass != null)
    }

    fun apply() {
        check(!committed && !rollbackComplete)
        oldFiles.sorted().forEach { relativePath ->
            val source = File(passDirectory, relativePath)
            if (!operations.exists(source)) {
                throw IOException("Managed pass file disappeared before replacement")
            }
            operations.copy(source, File(backupDirectory, relativePath))
        }
        if (!operations.exists(passDirectory)) {
            operations.ensureDirectory(passDirectory)
            createdPassDirectory = true
        }
        liveTouched = true
        (oldFiles - newFiles).sorted().forEach { relativePath ->
            operations.delete(File(passDirectory, relativePath))
            touchedOldFiles += relativePath
        }
        newFiles.sorted().forEach { relativePath ->
            val destination = File(passDirectory, relativePath)
            rememberMissingDirectories(destination.parentFile)
            val staged = File(stagedDirectory, relativePath)
            if (!operations.exists(staged)) {
                throw IOException("Staged pass file is missing")
            }
            operations.move(staged, destination)
            installedNewFiles += relativePath
            if (relativePath in oldFiles) touchedOldFiles += relativePath
        }
    }

    fun commit() {
        if (committed || rollbackComplete) return
        if (liveTouched) removeEmptyLocalizationDirectories()
        committed = true
        cleanupOperationDirectory()
    }

    fun rollback() {
        if (committed || rollbackComplete) return
        if (!liveTouched) {
            rollbackComplete = true
            cleanupOperationDirectory()
            return
        }
        var restored = true
        touchedOldFiles.sorted().forEach { relativePath ->
            if (relativePath in restoredOldFiles) return@forEach
            val backup = File(backupDirectory, relativePath)
            if (!operations.exists(backup)) {
                restored = false
                return@forEach
            }
            try {
                operations.move(backup, File(passDirectory, relativePath))
                restoredOldFiles += relativePath
            } catch (_: Exception) {
                restored = false
            }
        }
        (installedNewFiles - oldFiles).sorted().forEach { relativePath ->
            if (relativePath in removedNewFiles) return@forEach
            try {
                operations.delete(File(passDirectory, relativePath))
                removedNewFiles += relativePath
            } catch (_: Exception) {
                restored = false
            }
        }
        if (!restored) return
        cleanupCreatedDirectories()
        rollbackComplete = true
        cleanupOperationDirectory()
    }

    private fun collectManagedFiles(includeOriginal: Boolean): Set<String> {
        val files = linkedSetOf<String>()
        if (!operations.exists(passDirectory)) return files
        if (includeOriginal && File(passDirectory, OriginalPass.FILE_PATH).isFile) {
            files += OriginalPass.FILE_PATH
        }
        IMAGE_NAMES.forEach { name ->
            val file = File(passDirectory, "$name.png")
            if (file.isFile) files += "$name.png"
        }
        operations
            .listFiles(passDirectory)
            .filter { it.isDirectory && it.name.endsWith(LPROJ) }
            .forEach { languageDirectory ->
                operations
                    .listFiles(languageDirectory)
                    .filter { it.isFile && isManagedImage(it.name) }
                    .forEach { file -> files += "${languageDirectory.name}/${file.name}" }
            }
        return files
    }

    private fun isManagedImage(name: String): Boolean =
        IMAGE_NAMES.any { image ->
            name == "$image.png" || (name.startsWith("$image@") && name.endsWith(".png"))
        }

    private fun rememberMissingDirectories(directory: File?) {
        var current = directory
        while (current != null && current != passDirectory && !operations.exists(current)) {
            createdDirectories += current
            current = current.parentFile
        }
    }

    private fun removeEmptyLocalizationDirectories() {
        runCatching {
            operations
                .listFiles(passDirectory)
                .filter { it.isDirectory && it.name.endsWith(LPROJ) }
                .forEach { directory ->
                    if (operations.listFiles(directory).isEmpty()) operations.delete(directory)
                }
        }
    }

    private fun cleanupCreatedDirectories() {
        createdDirectories.sortedByDescending { it.path.length }.forEach { directory ->
            runCatching {
                if (operations.exists(directory) && operations.listFiles(directory).isEmpty()) {
                    operations.delete(directory)
                }
            }
        }
        if (createdPassDirectory) {
            runCatching {
                if (operations.exists(passDirectory) && operations.listFiles(passDirectory).isEmpty()) {
                    operations.delete(passDirectory)
                }
            }
        }
    }

    private fun cleanupOperationDirectory() {
        runCatching {
            operations.deleteRecursively(operationDirectory)
            if (operations.exists(workRoot) && operations.listFiles(workRoot).isEmpty()) {
                operations.delete(workRoot)
            }
        }
    }
}

internal suspend fun <T> withPassFileRollback(
    replacements: MutableList<PassFileReplacement>,
    isCommitted: suspend () -> Boolean = { false },
    block: suspend () -> T,
): T {
    var bodyCompleted = false
    try {
        val result = block()
        bodyCompleted = true
        replacements.asReversed().forEach { it.commit() }
        return result
    } catch (e: Throwable) {
        withContext(NonCancellable) {
            val committed =
                bodyCompleted &&
                    e is CancellationException &&
                    replacements.isNotEmpty() &&
                    runCatching { isCommitted() }.getOrDefault(false)
            if (committed) {
                replacements.asReversed().forEach { it.commit() }
            } else {
                replacements.asReversed().forEach { it.rollback() }
            }
        }
        throw e
    }
}
