package com.videodl.app

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex

class TaskSelectionTest {
    @Test fun reparseDoesNotChangeQueuedClip() {
        val card = VideoItem(1, "test", 0)
        card.key = "first"
        card.options = listOf(QualityOpt("HD", "HD", "video", 10, 1080, 2, choice = "137+140"))
        val task = DownloadTask(1, card, 0, false, false, 1.0 to 2.0)
        card.key = "again"
        card.options = listOf(card.options.first().copy(choice = "22"))
        assertEquals("first", task.parseKey)
        assertEquals("137+140", task.option.choice)
    }
}

class QueueOrderTest {
    private fun task(): DownloadTask {
        val card = VideoItem(1, "demo", 0)
        card.options = listOf(QualityOpt("HD", "HD", "video", 90, 720, 1))
        return DownloadTask(1, card, 0, false, false)
    }

    @Test fun backupSurvivesClosedScreen() {
        val t = task()
        val sent = mutableListOf<String>()
        t.deliver({ sent.add(it.cloudAccount) }, null)
        t.cloudAccount = "A"
        t.deliver({ sent.add(it.cloudAccount) }, null)
        assertEquals(listOf("A"), sent)
        var screens = 0
        val other = task().apply { cloudAccount = "B" }
        other.deliver({ sent.add(it.cloudAccount) }) { screens++ }
        assertEquals(listOf("A", "B"), sent)
        assertEquals(1, screens)
    }

    @Test fun sameNumberAfterRestartHasItsOwnGroup() {
        val first = task()
        val next = task()
        assertEquals(first.id, next.id)
        assertNotEquals(first.cloudGroup, next.cloudGroup)
        assertEquals(first.cloudGroup, first.cloudGroup)
    }

    @Test fun batchRequiresQueueConfirmation() {
        val owners = mutableMapOf(3L to "a", 4L to "b")
        var saved = owners.toMap()
        val first = PendingBackups(owners) { saved = owners.toMap() }
        var callback: ((Boolean) -> Unit)? = null
        first.send(3) { owner, ack -> assertEquals("a", owner); callback = ack }
        assertEquals("a", saved[3L])
        first.send(3) { _, _ -> error("重复提交") }
        callback!!(false)
        assertEquals("a", saved[3L])
        val after = saved.toMutableMap()
        val restored = PendingBackups(after) { saved = after.toMap() }
        restored.send(3) { owner, ack -> assertEquals("a", owner); ack(true) }
        restored.send(3) { _, _ -> error("已交给队列") }
        assertEquals(mapOf(4L to "b"), saved)
    }

    @Test fun removalNeedsEngineConfirmation() {
        val rows = mutableListOf(1, 2)
        val removal = BatchRemoval()
        val commit: () -> Unit = { rows.remove(1) }
        assertTrue(removal.begin())
        assertEquals(listOf(1, 2), rows)
        assertFalse(removal.begin())
        assertFalse(removal.finish("timeout", commit))
        assertEquals(listOf(1, 2), rows)
        assertTrue(removal.begin())
        val reply = EngineReply({ _, e -> removal.finish(e, commit) }) { _, _ -> error("页面已关闭") }
        reply.detach()
        reply.deliver(null, "")
        assertEquals(listOf(2), rows)
        assertFalse(removal.finish("", commit))
    }

    @Test fun sameFilenameInOtherChatStaysMarked() {
        val folder = java.io.File("first")
        val deleted = setOf(java.io.File(folder, "same.mp4").path)
        assertTrue(telegramFileMatches(folder.path, "same.mp4", deleted))
        assertFalse(telegramFileMatches("second", "same.mp4", deleted))
        assertFalse(telegramFileMatches("", "same.mp4", deleted))
    }

    private fun callback() = DownloadCallback { _, _, _, _ -> }

    @Test fun cancelWhileWaitingForEncoder() = runBlocking {
        val lock = Mutex(locked = true)
        var asked = 0
        val failed = runCatching {
            lock.withBurnSlot({ ++asked == 2 }) { error("不该开始") }
        }
        assertTrue(failed.exceptionOrNull() is java.util.concurrent.CancellationException)
        assertTrue(lock.isLocked)
        lock.unlock()
        assertEquals("next", lock.withBurnSlot({ false }) { "next" })
        assertFalse(lock.isLocked)
    }

    @Test fun showCancellationUntilWorkStops() {
        for (stage in listOf(TaskStatus.RUNNING, TaskStatus.MERGING, TaskStatus.SAVING, TaskStatus.BURNING)) {
            val t = task()
            val cb = callback()
            assertTrue(t.schedule())
            assertTrue(t.claim(false, cb))
            t.status = stage
            DownloadRepo.cancel(t)
            assertTrue(t.active)
            assertTrue(cb.cancelled)
            assertFalse(t.cancellable)
            assertFalse(t.accepts(cb))
        }
    }

    @Test fun cancelWhileWaitingForMain() {
        val t = task()
        assertTrue(t.schedule())
        DownloadRepo.cancel(t)
        assertFalse(t.claim(false, callback()))
        assertFalse(t.claim(true, callback()))
        assertEquals("cancelled", t.status)
        assertFalse(t.heldByNet)
    }

    @Test fun pauseAndResumeWhileStillWaiting() {
        val t = task()
        assertTrue(t.schedule())
        repeat(20) {
            assertTrue(DownloadRepo.pause(t, byNet = true))
            DownloadRepo.resume(t)
            assertFalse(t.schedule())
        }
        val cb = callback()
        assertTrue(t.claim(false, cb))
        assertSame(cb, t.callback)
        assertFalse(t.claim(false, callback()))
        assertEquals("running", t.status)
        DownloadRepo.cancel(t)
        assertTrue(cb.cancelled)
        assertFalse(t.accepts(cb))
    }

    @Test fun oldProgressCannotOverwriteRetry() {
        val t = task()
        val old = callback()
        assertTrue(t.schedule())
        assertTrue(t.claim(false, old))
        assertTrue(t.accepts(old))
        t.status = "failed"
        assertFalse(t.accepts(old))
        t.status = "queued"             // 清理还没结束就重试
        assertFalse(t.schedule())
        t.stopped()
        val next = callback()
        assertTrue(t.schedule())
        assertTrue(t.claim(false, next))
        assertFalse(t.accepts(old))
        assertTrue(t.accepts(next))
    }

    @Test fun networkChangesJustAsSlotOpens() {
        val t = task()
        assertTrue(t.schedule())
        assertFalse(t.claim(true, callback()))
        assertEquals("paused", t.status)
        assertTrue(t.heldByNet)
        assertEquals(null, t.callback)
    }

    @Test fun serviceStartFailureRollsBackAndRetriesOnce() {
        val t = task()
        DownloadRepo.tasks.add(t)
        try {
            var starts = 0
            var workers = 0
            DownloadRepo.start(t, startService = {
                starts++
                throw IllegalStateException("foreground denied")
            }, launchTask = { workers++ })
            assertEquals(TaskStatus.FAILED, t.status)
            assertEquals("foreground denied", t.error)
            assertEquals(1, starts)
            assertEquals(0, workers)
            assertFalse(t.claim(false, callback()))
            DownloadRepo.retry(t, startService = { starts++ }, launchTask = { workers++ })
            assertEquals(TaskStatus.QUEUED, t.status)
            assertEquals("", t.error)
            assertEquals(2, starts)
            assertEquals(1, workers)
            DownloadRepo.start(t, startService = { starts++ }, launchTask = { workers++ })
            DownloadRepo.retry(t, startService = { starts++ }, launchTask = { workers++ })
            assertEquals(2, starts)
            assertEquals(1, workers)
            assertTrue(t.claim(false, callback()))
            assertEquals(TaskStatus.RUNNING, t.status)
        } finally {
            DownloadRepo.tasks.remove(t)
        }
    }

    @Test fun serviceStartFailureDoesNotCatchCancellationOrError() {
        val cancelled = task()
        val cancellation = runCatching {
            cancelled.schedule { throw java.util.concurrent.CancellationException("stop") }
        }.exceptionOrNull()
        assertTrue(cancellation is java.util.concurrent.CancellationException)
        assertEquals(TaskStatus.QUEUED, cancelled.status)
        assertEquals("", cancelled.error)
        assertTrue(cancelled.schedule {})
        val failed = task()
        val error = runCatching {
            failed.schedule { throw AssertionError("fatal") }
        }.exceptionOrNull()
        assertTrue(error is AssertionError)
        assertEquals(TaskStatus.QUEUED, failed.status)
        assertEquals("", failed.error)
        assertTrue(failed.schedule {})
    }
}

class CloudCopyTest {
    @Test fun folderBackupRespectsTheNetworkBeforeReading() {
        val cache = kotlin.io.path.createTempDirectory().toFile()
        try {
            val bytes = ByteArray((1 shl 20) + 123) { 7 }
            val out = java.io.ByteArrayOutputStream()
            assertEquals(Storage.digest(bytes.inputStream()), Storage.writeAndHash(out) { it.write(bytes) })
            assertTrue(bytes.contentEquals(out.toByteArray()))
            val original = java.io.File(cache, "mine").apply { writeText("personal") }
            val check = bytes.inputStream()
            var reads = 0
            assertTrue(runCatching {
                Storage.digest(check) { if (++reads == 2) error("metered") }
            }.isFailure)
            assertEquals(bytes.size - 65536, check.available())
            val input = bytes.inputStream()
            assertTrue(runCatching {
                Storage.copyUpload(cache, input, "same.jpg") { error("metered") }
            }.isFailure)
            assertEquals(bytes.size, input.available())
            var calls = 0
            assertTrue(runCatching {
                Storage.copyUpload(cache, input, "same.jpg") { if (++calls == 2) error("metered") }
            }.isFailure)
            assertEquals(123, input.available())
            assertEquals(listOf(original), cache.walk().filter { it.isFile }.toList())
            assertEquals("personal", original.readText())
        } finally {
            cache.deleteRecursively()
        }
    }

    @Test fun sameNameCopiesStaySeparate() {
        val cache = kotlin.io.path.createTempDirectory().toFile()
        try {
            val original = java.io.File(cache, "cloud_upload/same.jpg")
            original.parentFile!!.mkdirs()
            original.writeText("mine")
            val a = Storage.copyUpload(cache, "photo A".byteInputStream(), "same.jpg")
            val b = Storage.copyUpload(cache, "photo B".byteInputStream(), "same.jpg")
            assertEquals("photo A", a.readText())
            assertEquals("photo B", b.readText())
            assertTrue(Storage.dropUpload(cache, a))
            assertFalse(Storage.dropUpload(cache, original))
            assertEquals("mine", original.readText())
            assertEquals("photo B", b.readText())
        } finally {
            cache.deleteRecursively()
        }
    }
}

class GalleryProgressTest {
    @Test fun retryKeepsTheVideoWhenMotionPhotoPackingChanges() {
        val progress = GalleryProgress()
        fun save(number: Int, role: String, format: String) = progress.save(number, role, format, { true }) {
            SavedOutput("uri-$number-$format", role, format, number, "file")
        }
        save(1, "image", "jpg")
        assertTrue(runCatching { progress.save(1, "live", "mp4", { true }) { error("no space") } }.isFailure)
        assertEquals("MP.jpg", save(1, "image", "MP.jpg").single().format)
        assertEquals("MP.jpg", save(1, "image", "jpg").single().format)
        assertTrue(save(1, "live", "mp4").isEmpty())
        val pair = save(9, "image", "jpg") + save(9, "live", "mp4")
        assertEquals(pair, save(9, "image", "MP.jpg"))
    }

    @Test fun retryOnlyReusesAnUnchangedFile() {
        val progress = GalleryProgress()
        val album = mutableMapOf("neighbor" to "other-task")
        var count = 0
        fun save() = progress.save(1, "image", "jpg", { album[it.uri] == it.identity }) {
            val uri = "file-" + (++count)
            album[uri] = "photo"
            SavedOutput(uri, "image", "jpg", 1, "photo")
        }.single()
        val first = save()
        album[first.uri] = "personal"
        val second = save()
        assertNotEquals(first.uri, second.uri)
        assertSame(second, save())
        album.remove(second.uri)
        val third = save()
        assertEquals("photo", album[third.uri])
        assertEquals("personal", album[first.uri])
        assertEquals("other-task", album["neighbor"])
        assertEquals(3, count)
    }

    @Test fun partialSaveRetriesOnlyTheMissingUris() {
        val progress = GalleryProgress()
        val saved = mutableListOf<String>()
        fun save(n: Int, role: String) = progress.save(n, role, "ext", { true }) {
            saved += "$n:$role"
            SavedOutput("uri-${saved.size}", role, "ext", n, "file")
        }.single()
        val first = save(1, "image")
        assertTrue(runCatching { progress.save(9, "image", "ext", { true }) { error("disk full") } }.isFailure)
        assertSame(first, save(1, "image"))
        save(9, "image")
        save(9, "live")
        assertEquals(listOf("1:image", "9:image", "9:live"), saved)
    }
}
