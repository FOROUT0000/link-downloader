package com.videodl.app

import android.app.Application
import android.net.Uri
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateListOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import java.io.File
import java.util.concurrent.atomic.AtomicLong

/**
 * [burn]：生成弹幕版（只保留弹幕版）；[saveCover]：同时把封面存到相册。都在加入下载时按当时的开关决定。
 * [section]：只下载这一段（开始秒、结束秒）。
 */
class DownloadTask(val id: Long, item: VideoItem, optIndex: Int, val burn: Boolean, val saveCover: Boolean,
                   val section: Pair<Double, Double>? = null) {
    // 原卡片关掉、重新解析、登录解锁清晰度，都不改变已加入的任务。
    val card = item.identity
    val parseKey = item.key
    val videoKey = item.videoKey
    val option = item.options[optIndex]
    val platform = item.platform
    val thumbnail = item.thumbnail
    val duration = item.duration
    val imageCount = item.images.size
    val tag = option.tag + (section?.let { " · 片段 ${Clip.clock(it.first)}～${Clip.clock(it.second)}" } ?: "")
    var savedTag = tag                              // 实际下载的格式（自动换格式重试时会变）
    val title = item.title
    // queued / running / merging / converting / burning / saving / finishing / done / failed / cancelled / paused
    // finishing：视频已经存好，只剩字幕、封面、记历史这些很快的收尾，不能再取消（免得「已取消」了文件却在）
    // paused：暂停（现在只有流量保护会暂停）。已经下的留在临时文件夹里，继续时接着下
    var status by mutableStateOf(TaskStatus.QUEUED)
    /** 是流量保护（NetGuard）暂停的：连回 Wi-Fi 自动继续 */
    var heldByNet by mutableStateOf(false)
    /** 用户在移动数据下自己点了「继续」：流量保护不再拦它 */
    @Volatile var exemptNet = false
    /** 正在暂停：下载停下来以后记成 paused（而不是 cancelled），临时文件夹留着 */
    @Volatile var pausing = false
    var progress by mutableStateOf(0f)
    var done by mutableStateOf(0L)
    var total by mutableStateOf(section?.takeIf { item.duration > 0 }?.let { (a, b) -> (option.size * (b - a) / item.duration).toLong() }
        ?: option.size)
    var speed by mutableStateOf(0L)
    var stage by mutableStateOf("")
    var error by mutableStateOf("")
    var note by mutableStateOf("")                  // 完成时的补充说明（如弹幕版失败改存原视频）
    var savedUri by mutableStateOf<Uri?>(null)
    var outputs: List<SavedOutput> = emptyList()
    internal val gallery = GalleryProgress()
    var mime = "video/mp4"
    var subCount by mutableStateOf(0)
    /** 第一次下到字幕：在这个任务下面说明怎么显示（只出现这一次） */
    var subHint by mutableStateOf(false)
    var coverSaved by mutableStateOf(false)
    val cloudGroup = "task:${java.util.UUID.randomUUID()}"
    internal fun deliver(upload: (DownloadTask) -> Unit, screen: ((DownloadTask) -> Unit)?) {
        // 备份由下载进程接手，页面可能已划掉。
        if (cloud) upload(this)
        screen?.invoke(this)
    }
    var cloudAccount = ""
    val cloud get() = cloudAccount.isNotEmpty()
    var burned by mutableStateOf(false)
    var diag by mutableStateOf("")                  // 弹幕版的诊断信息（源视频参数、编码器能力），任务卡片上可以查看
    @Volatile var callback: DownloadCallback? = null
        private set

    // 以下队列操作只在主线程做。等位置、正在下和清理文件共用一个执行者。
    private var scheduled = false

    internal fun schedule(startService: () -> Unit = {}): Boolean {
        if (scheduled || status != TaskStatus.QUEUED) return false
        scheduled = true
        var started = false
        try {
            startService()
            started = true
            return true
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            status = TaskStatus.FAILED
            error = e.message ?: e.javaClass.simpleName
            return false
        } finally {
            if (!started) scheduled = false
        }
    }

    internal fun claim(blocked: Boolean, cb: DownloadCallback): Boolean {
        if (!scheduled || status != TaskStatus.QUEUED || callback != null) return false
        if (blocked && !exemptNet) {
            status = TaskStatus.PAUSED
            heldByNet = true
            return false
        }
        pausing = false
        callback = cb
        status = TaskStatus.RUNNING
        return true
    }

    internal fun accepts(cb: DownloadCallback) = callback === cb && !cb.cancelled && status == TaskStatus.RUNNING

    internal fun stopped() {
        cancelling = false
        callback = null
        scheduled = false
    }
    /** 图文帖：只下这几张（第几张，从 1 起）；null = 全部 */
    var pick: List<Int>? = null
    /** 存到哪了（给用户看，如「「下载/链接解析下载器」」）：存的时候记下，之后改了保存位置也不变 */
    var savedWhere by mutableStateOf("")
    val active get() = status in ACTIVE
    var cancelling by mutableStateOf(false)
        internal set
    val cancellable get() = status in ACTIVE && status != TaskStatus.FINISHING && !cancelling
    val isCancelled get() = callback?.cancelled == true

    companion object {
        val ACTIVE = setOf(TaskStatus.QUEUED, TaskStatus.RUNNING, TaskStatus.MERGING, TaskStatus.CONVERTING, TaskStatus.BURNING, TaskStatus.SAVING, TaskStatus.FINISHING)
        const val DANMAKU_SUFFIX = " 弹幕版"      // 历史记录里的清晰度后缀，用来区分原视频和弹幕版
    }
}

/**
 * 下载队列：独立于界面存在（界面关掉、切到后台也继续），由 DownloadService 保持前台运行并在通知栏显示进度。
 * 所有 Compose 状态只在主线程修改。
 */
object DownloadRepo {
    val tasks = mutableStateListOf<DownloadTask>()
    var onMessage: ((String) -> Unit)? = null
    /** 下载完成：界面据此刷新「已下载」标记、历史记录。 */
    var onDone: ((DownloadTask) -> Unit)? = null
    /** 界面上的开关（加入下载时读取） */
    @Volatile var wantSubs = true
    @Volatile var wantCover = false
    @Volatile var cloudAccount = ""          // 加入下载时决定是否上传、传到哪个账号
    @Volatile var wantDanmaku = false
    @Volatile var danmakuFps = 60            // 弹幕版里弹幕的帧率：60 / 120（画面保持原来的帧率）
    @Volatile var danmakuArea = 75           // 弹幕显示范围：画面高度的百分之几
    @Volatile var danmakuHevc = false        // 手机的 H.264 编码器跑不了时，允许弹幕版改用 H.265
    @Volatile var danmakuPreferFps = false   // 分辨率和 120 帧不能兼得时：保持 120 帧（降低分辨率）；否则保持分辨率（降为 60 帧）

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val slots = Semaphore(2)
    // 弹幕版一次只生成一个：硬件编码器同时开两路 4K 高帧率很容易超出手机的能力（第二路直接失败，退回原帧率）
    private val burnLock = Mutex()
    private val ids = AtomicLong(1)
    private lateinit var app: Application

    private var cleaned = false

    fun attach(ctx: Application) {
        app = ctx
        if (cleaned) return                     // 界面重新打开时也会来：下载可能还在进行，只在进程刚启动时清一次
        cleaned = true
        // 上次没下完 App 就被关掉，临时文件会留下来：任务列表不保存到下次，这些续不上了，只占空间。
        // 先改名再慢慢删，不挡着新任务用同一个文件夹
        val left = File(app.cacheDir, "dl")
        if (left.exists()) left.renameTo(File(app.cacheDir, "dl_old_${System.currentTimeMillis()}"))
        scope.launch {
            app.cacheDir.listFiles { f -> f.name.startsWith("dl_old_") }?.forEach { it.deleteRecursively() }
        }
    }

    val activeTasks get() = tasks.filter { it.active }

    /** 这个选项下载时会不会生成弹幕版 */
    fun willBurn(item: VideoItem, index: Int) =
        wantDanmaku && item.danmaku && item.options.getOrNull(index)?.kind == "video"

    fun enqueue(item: VideoItem, index: Int, section: Pair<Double, Double>? = null) {
        val task = DownloadTask(ids.getAndIncrement(), item, index, willBurn(item, index), wantCover, section)
        if (!PyBridge.retain(task.parseKey)) return
        task.cloudAccount = cloudAccount
        if (item.options.getOrNull(index)?.kind == "gallery") task.pick = item.pick?.sorted()
        tasks.add(0, task)
        start(task)
    }

    fun retry(task: DownloadTask) {
        retry(task, { DownloadService.start(app) }, { runDownloadTask(it) })
    }

    internal fun retry(task: DownloadTask, startService: () -> Unit, launchTask: (DownloadTask) -> Unit) {
        if (task !in tasks || task.status !in setOf(TaskStatus.FAILED, TaskStatus.CANCELLED)) return
        task.status = TaskStatus.QUEUED; task.error = ""; task.note = ""; task.stage = ""; task.progress = 0f; task.done = 0; task.speed = 0
        start(task, startService, launchTask)
    }

    fun cancel(task: DownloadTask) {
        task.pausing = false
        task.heldByNet = false
        if (task.active && task.status != TaskStatus.QUEUED && task.status != TaskStatus.FINISHING)
            task.cancelling = true
        task.callback?.cancelled = true
        if (task.status == TaskStatus.QUEUED) task.status = TaskStatus.CANCELLED
        if (task.status == TaskStatus.PAUSED) {
            task.status = TaskStatus.CANCELLED
            task.heldByNet = false
            workDir(task).deleteRecursively()
        }
    }

    fun remove(task: DownloadTask) {
        if (task.active) return
        if (task.status == TaskStatus.PAUSED || task.status == TaskStatus.FAILED) workDir(task).deleteRecursively()
        if (tasks.remove(task) && task.status != TaskStatus.DONE) PyBridge.release(task.parseKey)
    }

    /**
     * 暂停（流量保护用）：正在下的停下来，已经下的留在临时文件夹，继续时接着下（Python 那边的 .part + .vdstate）；
     * 排队的直接标成暂停。合并、保存这些不用网络的步骤不打断。返回是否暂停了。
     */
    fun pause(task: DownloadTask, byNet: Boolean = false): Boolean {
        if (byNet && task.exemptNet) return false
        when (task.status) {
            TaskStatus.QUEUED -> { task.status = TaskStatus.PAUSED; task.heldByNet = byNet }
            TaskStatus.RUNNING -> { task.heldByNet = byNet; task.pausing = true; task.callback?.cancelled = true }
            else -> return false
        }
        return true
    }

    /** 继续暂停的任务。[byUser]：用户自己点的，在移动数据下也照下（流量保护不再拦它） */
    fun resume(task: DownloadTask, byUser: Boolean = false) {
        if (task.status != TaskStatus.PAUSED) return
        if (byUser && NetGuard.blocked) task.exemptNet = true
        task.heldByNet = false
        task.pausing = false
        task.status = TaskStatus.QUEUED
        task.error = ""
        start(task)
    }

    private fun workDir(task: DownloadTask) = File(app.cacheDir, "dl/${task.id}")

    internal fun start(task: DownloadTask, startService: () -> Unit = { DownloadService.start(app) },
                       launchTask: (DownloadTask) -> Unit = { runDownloadTask(it) }) {
        if (!task.schedule(startService)) return
        launchTask(task)
    }

    private fun runDownloadTask(task: DownloadTask) {
        scope.launch {
            slots.withPermit {
                // 排到位置时再在主线程确认一次。每次执行都有独立的回调，也用它识别过期的进度消息。
                lateinit var cb: DownloadCallback
                cb = DownloadCallback { d, t, sp, st ->
                    scope.launch(Dispatchers.Main) progress@{
                        if (!task.accepts(cb)) return@progress
                        // HLS / DASH 的总大小是边下边估的，算出来的百分比会来回跳：数据没变少就不往回退（从头重下时数据会变少，照实写）
                        val p = if (t > 0) (d.toFloat() / t).coerceIn(0f, 1f) else 0f
                        task.progress = if (d >= task.done) maxOf(p, task.progress) else p
                        // 只下一段时，定位好才知道要下多少（这之前 t 是 0）：先不写总大小，按时长估的那个常常比已经下的还小
                        task.done = d; if (t > 0 || task.section != null) task.total = t; task.speed = sp; task.stage = st
                    }
                }
                val claimed = withContext(Dispatchers.Main) {
                    val queued = task.status == TaskStatus.QUEUED
                    val ok = task.claim(NetGuard.blocked, cb)
                    if (queued && !ok && task.heldByNet) NetGuard.held()
                    ok
                }
                if (!claimed) return@withPermit
                val work = workDir(task)
                var keep = false                // 下载失败：已经下的留着，点重试接着下
                try {
                    if (cb.cancelled) throw CancellationException("已取消")
                    work.mkdirs()
                    val r = if (task.section != null) Clip.download(task, work, cb) { cb.cancelled }
                            else PyBridge.download(task.parseKey, task.option.choice, work.absolutePath, cb, wantSubs,
                                task.pick?.joinToString(",") ?: "")
                    if (r.has("error")) {
                        if (cb.cancelled || r.optBoolean("cancelled")) throw CancellationException("已取消")
                        keep = true
                        setStatus(task, TaskStatus.FAILED, r.getString("error"))
                        Notifier.failed(app, task)
                        return@withPermit
                    }
                    val files = r.getJSONArray("files").let { a -> List(a.length()) { File(a.getString(it)) } }
                    val stop = { cb.cancelled }
                    if (stop()) throw CancellationException("已取消")
                    if (r.optBoolean("gallery")) {
                        saveGallery(task, r, files, stop)
                        return@withPermit
                    }
                    var ext = r.optString("ext", "mp4")
                    var mergeNote = ""
                    var output = if (files.size == 2) {
                        setStatus(task, TaskStatus.MERGING)
                        val webm = ext == "webm"          // YouTube 2K/4K 的 VP9 只能合并成 WebM
                        File(work, if (webm) "merged.webm" else "merged.mp4").also {
                            mergeNote = Muxer.merge(files[0], files[1], it, webm, isCancelled = stop)
                            ext = if (webm) "webm" else "mp4"
                        }
                    } else files[0]
                    // HLS 下载得到的往往是 MPEG-TS（哪怕名字叫 .mp4）：重新封装成标准 MP4，相册缩略图、拖动进度都正常
                    if (r.optBoolean("extractAudio")) {
                        setStatus(task, TaskStatus.CONVERTING)
                        withContext(Dispatchers.Main) { task.stage = "提取音轨" }
                        val audio = File(work, "track.m4a")
                        Muxer.remux(output, audio, audioOnly = true, isCancelled = stop)
                        output = audio
                        ext = "m4a"
                    } else if (files.size == 1 && Muxer.isMpegTs(output)) {
                        setStatus(task, TaskStatus.CONVERTING)
                        val mp4 = File(work, "remux.mp4")
                        try {
                            Muxer.remux(output, mp4, isCancelled = stop)
                            output = mp4
                            ext = "mp4"
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            mp4.delete()
                            ext = "ts"        // 封装不了就按实际格式保存，文件名和内容一致
                        }
                    }
                    // X 的动图：X 给的是 MP4，转回 GIF（选「MP4 视频」的不转，r 里没有 gif）
                    if (r.has("gif")) {
                        setStatus(task, TaskStatus.CONVERTING)
                        withContext(Dispatchers.Main) { task.stage = "转成 GIF" }
                        val gif = File(work, "out.gif")
                        try {
                            mergeNote = GifMaker.make(output, gif, r.getLong("gif"), stop).note
                            output = gif
                            ext = "gif"
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            android.util.Log.w("videodl", "转成 GIF 失败", e)
                            gif.delete()
                            mergeNote = "转成 GIF 失败，已存成 MP4 视频（${e.message ?: e.javaClass.simpleName}）"
                        }
                    }
                    val base = Storage.safeName(r.getString("title")) + " [${r.getString("tag")}]"
                    val usedChoice = r.getString("choice")
                    val notes = listOfNotNull(
                        r.optString("fallback").takeIf { it.isNotEmpty() }?.let { "$it 下载失败，已自动改为 ${r.getString("tag")}" },
                        r.optString("note").takeIf { it.isNotEmpty() },         // 「服务器上缺了 2 小段视频（约 4 秒），已跳过」
                        mergeNote.takeIf { it.isNotEmpty() })
                    if (notes.isNotEmpty()) withContext(Dispatchers.Main) { task.note = notes.joinToString("；") }
                    var name = "$base.$ext"
                    var danmakuXml: File? = null

                    // ---- 弹幕版：把弹幕画进视频；失败就保存原视频，不让用户白等
                    if (task.burn) {
                        setStatus(task, TaskStatus.BURNING)
                        try {
                            val burned = burnDanmaku(task, work, output, files[0].length(), r.optDouble("start", 0.0), r.optDouble("end", 0.0))
                            output = burned.first
                            danmakuXml = burned.second
                            ext = "mp4"
                            name = "$base [弹幕版].mp4"
                            withContext(Dispatchers.Main) { task.burned = true }
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            withContext(Dispatchers.Main) {
                                task.note = listOf(task.note, "弹幕版生成失败，已保存原视频（${e.message ?: e.javaClass.simpleName}）")
                                    .filter { it.isNotEmpty() }.joinToString("；")
                            }
                        }
                    }

                    if (stop()) throw CancellationException("已取消")
                    setStatus(task, TaskStatus.SAVING)
                    task.mime = Storage.mimeOf(ext)
                    val file = Storage.saveMedia(app, output, name, task.mime, isCancelled = stop)
                    val uri = file.uri
                    val where = if (task.mime.startsWith("image/")) Storage.describePictures(app).let { if ('「' in it) it else "「$it」" }
                                else "「${Storage.describe(app)}」"
                    setStatus(task, TaskStatus.FINISHING)          // 视频已经存好：剩下的收尾很快，不再响应取消
                    val savedBase = name.substringBeforeLast('.')
                    val outputs = mutableListOf(SavedOutput.capture(app, file, "main", ext))
                    // 原始弹幕存进「弹幕数据」文件夹（和电脑版一样，留给以后的播放器用）
                    danmakuXml?.let { xml ->
                        runCatching {
                            val saved = Storage.saveExtra(app, xml, "$savedBase.xml", "text/xml", Storage.DANMAKU_FOLDER)
                            outputs += SavedOutput.capture(app, saved, "danmaku", "xml")
                        }
                    }
                    // 字幕放进「字幕」文件夹，文件名和视频同名（如 标题 [1080P].zh-CN.srt）：主文件夹里只有视频
                    val subs = r.optJSONArray("subs")
                    var subCount = 0
                    for (i in 0 until (subs?.length() ?: 0)) {
                        val sub = subs!!.getJSONObject(i)
                        runCatching {
                            val saved = Storage.saveExtra(app, File(sub.getString("path")),
                                "$savedBase.${sub.getString("lang")}.${sub.optString("ext", "srt")}", "application/x-subrip",
                                Storage.SUBS_FOLDER)
                            outputs += SavedOutput.capture(app, saved, "subtitle", sub.optString("ext", "srt"))
                            subCount++
                        }
                    }
                    val cover = if (task.saveCover) saveCover(task.parseKey, Storage.safeName(r.getString("title")), work) else null
                    if (cover != null) outputs += SavedOutput.capture(app, cover, "cover", "jpg")
                    val coverOk = cover != null
                    task.outputs = outputs
                    val suffix = (task.section?.let { (a, b) -> "] [片段 ${Clip.label(a)}-${Clip.label(b)}" } ?: "") +      // 和电脑版记的一样
                        if (task.burned) DownloadTask.DANMAKU_SUFFIX else ""
                    runCatching { PyBridge.historyAdd(task.parseKey, usedChoice, uri.toString(), output.length(), outputs, suffix) }
                    withContext(Dispatchers.Main) {
                        task.savedUri = uri
                        task.savedWhere = where
                        task.savedTag = r.getString("tag")
                        // 完成后显示存下来的文件真正的大小：下载时的是音视频两路加起来的（有的还是估计的），弹幕版更是重新编码过
                        task.done = output.length()
                        task.total = output.length()
                        task.subCount = subCount
                        task.coverSaved = coverOk
                        task.progress = 1f
                        PyBridge.release(task.parseKey)
                        task.status = TaskStatus.DONE
                        val extras = listOfNotNull(
                            if (task.burned) "弹幕版" else null,
                            if (subCount > 0) "$subCount 个字幕" else null,
                            if (coverOk) "封面" else null,
                        )
                        onMessage?.invoke("✓ 已保存到$where" +
                            if (extras.isNotEmpty()) "（${extras.joinToString("、")}）" else "")
                        task.deliver({ (app as LinkApplication).cloud.uploadTask(it) }, onDone)
                    }
                    Notifier.done(app, task)
                } catch (e: CancellationException) {
                    // 刚下完、正在合并时赶上暂停：也记成暂停，继续时文件都在，直接重新合并
                    withContext(Dispatchers.Main) {
                        // 重试或继续可能在后台清理之前发生，先定下这次的文件要不要留。
                        keep = task.pausing
                        task.status = if (keep) TaskStatus.PAUSED else TaskStatus.CANCELLED
                        task.error = if (keep) "" else "已取消"
                        task.speed = 0
                    }
                } catch (e: Exception) {
                    setStatus(task, TaskStatus.FAILED, e.message ?: e.javaClass.simpleName)
                    Notifier.failed(app, task)
                } finally {
                    // 暂停的留着，继续时接着下。合并、保存时出错的不留：万一是下坏了，重试要从头下
                    if (!keep) work.deleteRecursively()
                }
            }
            // 流量保护暂停到一半时已经连回 Wi-Fi（或用户同意用流量）：停下来后马上接着下
            withContext(Dispatchers.Main) {
                task.stopped()
                if (task in tasks) {
                    if (task.status == TaskStatus.QUEUED) start(task) else NetGuard.onVideoStopped(task)
                }
            }
        }
    }

    /** 图文帖：图片（和实况视频）存进相册的「链接解析下载器/<标题>」文件夹；只有一张图时直接放在「链接解析下载器」里 */
    private suspend fun saveGallery(task: DownloadTask, r: org.json.JSONObject, files: List<File>, stop: () -> Boolean) {
        setStatus(task, TaskStatus.SAVING)
        val title = Storage.safeName(r.getString("title"), 40)
        // 帖子里不止一张（只选了其中一张也算）：放进以标题命名的文件夹、保留原来的序号，以后补下别的不会乱
        val multi = files.size > 1 || r.optInt("count", files.size) > 1
        val folder = if (multi) title else ""
        val outputs = mutableListOf<SavedOutput>()
        val numbers = r.getJSONArray("numbers")
        var total = 0L
        for ((i, f) in files.withIndex()) {
            if (stop()) throw CancellationException("已取消")
            val mime = Storage.mimeOf(f.extension)
            val ext = if (f.name.endsWith(".MP.jpg")) "MP.jpg" else f.extension        // 动态照片：相册靠这个结尾认
            val number = numbers.getInt(i)
            val role = if (mime.startsWith("video/")) "live" else "image"
            outputs += task.gallery.save(number, role, ext, { it.unchanged(app) }) {
                val file = Storage.saveToPictures(app, f, folder, if (multi) f.name else "$title.$ext", mime, stop)
                SavedOutput.capture(app, file, role, ext, number)
            }
            if (i == 0) task.mime = mime
            total += f.length()
        }
        setStatus(task, TaskStatus.FINISHING)
        val usedChoice = r.getString("choice")
        val first = Uri.parse(outputs.first().uri)
        task.outputs = outputs
        runCatching { PyBridge.historyAdd(task.parseKey, usedChoice, first.toString(), total, outputs) }
        val count = r.optInt("images", r.optInt("count", files.size))
        val where = Storage.describePictures(app).let { w ->
            if (w.startsWith("相册「")) w.dropLast(1) + (if (folder.isNotEmpty()) "/$folder" else "") + "」"
            else "「$w" + (if (folder.isNotEmpty()) "/$folder" else "") + "」"
        }
        withContext(Dispatchers.Main) {
            task.savedUri = first
            task.savedWhere = where
            task.savedTag = r.getString("tag")
            task.done = total
            task.total = total
            task.progress = 1f
            PyBridge.release(task.parseKey)
            task.status = TaskStatus.DONE
            onMessage?.invoke("✓ 已保存 $count 张图片到$where")
            task.deliver({ (app as LinkApplication).cloud.uploadTask(it) }, onDone)
        }
        Notifier.done(app, task)
    }

    /** 返回 (弹幕版视频, 原始弹幕 XML) */
    private suspend fun burnDanmaku(task: DownloadTask, work: File, video: File, videoStreamBytes: Long,
                                    start: Double, end: Double): Pair<File, File> {
        if (burnLock.isLocked) withContext(Dispatchers.Main) { task.stage = "等前一个弹幕版生成完"; task.progress = 0f }
        return burnLock.withBurnSlot({ task.isCancelled }) {
            burnDanmakuNow(task, work, video, videoStreamBytes, start, end)
        }
    }

    private suspend fun burnDanmakuNow(task: DownloadTask, work: File, video: File, videoStreamBytes: Long,
                                       start: Double, end: Double): Pair<File, File> {
        withContext(Dispatchers.Main) { task.stage = "获取弹幕"; task.progress = 0f }
        val dm = PyBridge.danmakuPrepare(task.parseKey, task.option.choice, File(work, "dm").absolutePath, start, end, danmakuArea)
        if (dm.has("error")) error(dm.getString("error"))
        val layout = DanmakuBurner.loadLayout(File(dm.getString("layout")))
        val out = File(work, "danmaku.mp4")
        withContext(Dispatchers.Main) { task.stage = "${layout.items.size} 条弹幕" }
        val run = task.callback
        val want = danmakuFps
        withContext(Dispatchers.Main) { task.stage = "${layout.items.size} 条弹幕 · ${want} 帧" }
        val got = DanmakuBurner.burn(app, video, out, layout, videoStreamBytes, want, danmakuHevc, danmakuPreferFps,
            onPlan = { plan ->       // 实际用的方案（可能和想要的不一样：降了帧率 / 分辨率、换了 H.265）
                if (task.callback === run && task.status == TaskStatus.BURNING && run?.cancelled == false)
                    task.stage = "${layout.items.size} 条弹幕 · ${plan.fps} 帧" +
                    (if (plan.outH != 0 && plan.note.contains("降为")) " · ${DanmakuGl.resLabel(minOf(plan.outW, plan.outH))}" else "") +
                    (if (plan.hevc) " · H.265" else "")
            },
            onProgress = { p -> if (task.callback === run && task.status == TaskStatus.BURNING && run?.cancelled == false) task.progress = p / 100f },
            isCancelled = { task.callback?.cancelled == true })
        withContext(Dispatchers.Main) {
            task.diag = got.diag
            // 和设置的不一样（降了帧率 / 换了编码 / 降了分辨率）：把真实的原因告诉用户
            if (got.note.isNotEmpty()) task.note = listOf(task.note, got.note).filter { it.isNotEmpty() }.joinToString("；")
        }
        return out to File(dm.getString("xml"))
    }

    /** 下载封面并存到相册；失败不影响视频。 */
    fun saveCover(key: String, safeTitle: String, work: File): Storage.Written? = runCatching {
        val r = PyBridge.cover(key, File(work, "cover").absolutePath)
        if (r.has("error")) error(r.getString("error"))
        Storage.saveCover(app, File(r.getString("path")), "$safeTitle [封面]")
    }.getOrNull()

    private suspend fun setStatus(task: DownloadTask, status: String, error: String = "") =
        withContext(Dispatchers.Main) { task.status = status; task.error = error; if (status != TaskStatus.RUNNING) task.speed = 0 }
}

/** 等上一条弹幕版释放编码器时也能取消，只释放本次拿到的锁。 */
internal suspend fun <T> Mutex.withBurnSlot(stopped: () -> Boolean, run: suspend () -> T): T {
    while (!tryLock()) {
        if (stopped()) throw CancellationException("已取消")
        delay(100)
    }
    try {
        if (stopped()) throw CancellationException("已取消")
        return run()
    } finally {
        unlock()
    }
}
