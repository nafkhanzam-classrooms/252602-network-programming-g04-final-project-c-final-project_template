/* ClassSync Web UI — logika browser.
 *
 * Berbicara ke Web Gateway lewat WebSocket. Browser mengirim {action:...},
 * gateway meneruskannya ke server ClassSync (TCP), lalu event server
 * (AUTH_OK, CLASS_JOINED, SLIDE_UPDATE, QUIZ_START, ANSWER_PROGRESS, QUIZ_END,
 * LEADERBOARD, ERROR) dikirim balik ke sini dan dirender real-time.
 */
(() => {
  "use strict";
  const $ = (id) => document.getElementById(id);

  // ---- State sesi browser ----
  let ws = null;
  let selectedRole = "host";
  let myUsername = "";
  let currentQuestionId = null;
  let myPick = null;

  // ---- State slide deck ----
  let classCode = "";
  let slideIndex = 0;
  let deck = { slides: [], usingDefault: false };
  const DEFAULT_SLIDES = [
    "/default_slides/slide_1.png",
    "/default_slides/slide_2.png",
    "/default_slides/slide_3.png",
  ];

  // ---- Util UI ----
  function setConn(state, text) {
    const dot = $("conn-dot");
    dot.className = "dot " + (state === "on" ? "dot-on" : state === "err" ? "dot-err" : "dot-off");
    $("conn-text").textContent = text;
  }
  function show(id) { $(id).classList.remove("hidden"); }
  function hide(id) { $(id).classList.add("hidden"); }
  function msg(id, text, kind) {
    const el = $(id);
    el.textContent = text || "";
    el.className = "msg" + (kind ? " " + kind : "");
  }

  function send(obj) {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
  }

  // ---- Koneksi ----
  function connectAndLogin() {
    const username = $("username").value.trim();
    const password = $("password").value;
    selectedRole = document.querySelector('input[name="role"]:checked').value;
    if (!username || !password) {
      msg("login-msg", "Username & password wajib diisi.", "err");
      return;
    }
    myUsername = username;

    const proto = location.protocol === "https:" ? "wss" : "ws";
    ws = new WebSocket(`${proto}://${location.host}/ws`);
    setConn("off", "Menghubungkan…");
    msg("login-msg", "Menghubungkan ke gateway…");

    ws.onopen = () => send({ action: "auth", username, password });
    ws.onclose = () => setConn("err", "WebSocket tertutup");
    ws.onerror = () => setConn("err", "WebSocket error");
    ws.onmessage = (ev) => {
      let data;
      try { data = JSON.parse(ev.data); } catch { return; }
      handle(data);
    };
  }

  // ---- Dispatcher pesan dari gateway/server ----
  function handle(m) {
    switch (m.type) {
      case "GATEWAY_STATUS": return onGatewayStatus(m);
      case "AUTH_OK":        return onAuthOk(m);
      case "AUTH_FAIL":      return msg("login-msg", "Login gagal: " + (m.reason || "kredensial salah"), "err");
      case "DUPLICATE_LOGIN":return msg("login-msg", "Username sudah login di sesi lain (4002).", "err");
      case "CLASS_CREATED":  return onClassReady(m, true);
      case "CLASS_JOINED":   return onClassReady(m, false);
      case "SLIDE_UPDATE":   return setSlide(m.slide_index);
      case "SLIDE_DECK_UPDATED": return loadManifest();
      case "QUIZ_START":     return onQuizStart(m);
      case "ANSWER_PROGRESS":return onProgress(m);
      case "QUIZ_END":       return onQuizEnd(m);
      case "LEADERBOARD":    return renderLeaderboard(m.rankings || []);
      case "ERROR":          return msg("app-msg", `Error ${m.code || ""}: ${m.message || ""}`, "err");
      default: return;
    }
  }

  function onGatewayStatus(m) {
    if (m.connected) setConn("on", "Terhubung");
    else setConn("err", m.message || "Terputus");
    if (m.message) msg("login-msg", m.message, m.connected ? "ok" : "err");
  }

  function onAuthOk(m) {
    myUsername = m.username || myUsername;
    hide("login-card");
    show("app");
    $("s-username").textContent = myUsername;
    $("s-role").textContent = selectedRole;
    setConn("on", "Login berhasil");
    msg("login-msg", "");

    if (selectedRole === "host") {
      show("host-setup");
      show("quiz-host");
    } else {
      show("participant-setup");
      show("quiz-participant");
    }
  }

  function onClassReady(m, isHost) {
    classCode = m.class_code || "";
    $("s-class").textContent = classCode || "–";
    slideIndex = m.slide_index || 0;
    $("s-slide").textContent = slideIndex;
    renderParticipants(m.participants || []);
    show("slide-card");
    if (isHost) { show("slide-controls"); show("slide-upload"); }
    loadManifest();
    msg("app-msg", isHost ? "Kelas dibuat. Bagikan class code ke participant." :
                            "Berhasil join kelas.", "ok");
  }

  function setSlide(idx) {
    slideIndex = (idx == null ? 0 : idx);
    $("s-slide").textContent = slideIndex;
    renderSlide();
  }

  // ---- Slide deck (gambar dari server lokal / default) ----
  async function loadManifest() {
    if (classCode) {
      try {
        const res = await fetch(`/slides/${encodeURIComponent(classCode)}/manifest.json`,
                                { cache: "no-store" });
        if (res.ok) {
          const mf = await res.json();
          if (mf && Array.isArray(mf.slides) && mf.slides.length) {
            deck = {
              slides: mf.slides.map((f) =>
                `/slides/${encodeURIComponent(classCode)}/${encodeURIComponent(f)}`),
              usingDefault: false,
            };
            renderSlide();
            return;
          }
        }
      } catch { /* fall through ke default */ }
    }
    deck = { slides: DEFAULT_SLIDES.slice(), usingDefault: true };
    renderSlide();
  }

  function renderSlide() {
    const n = deck.slides.length;
    const idx = Math.max(0, Math.min(slideIndex, n - 1));
    $("slide-count").textContent = n;
    $("slide-num").textContent = n ? idx + 1 : 0;
    $("slide-default").classList.toggle("hidden", !deck.usingDefault);
    const img = $("slide-img");
    if (n) {
      img.src = deck.slides[idx];
      img.classList.remove("hidden");
      hide("slide-empty");
    } else {
      img.removeAttribute("src");
      img.classList.add("hidden");
      show("slide-empty");
    }
  }

  async function uploadSlides() {
    if (!classCode) { msg("upload-msg", "Buat kelas dulu sebelum upload.", "err"); return; }
    const input = $("slide-files");
    const files = [...input.files];
    if (!files.length) { msg("upload-msg", "Pilih file gambar dulu.", "err"); return; }
    msg("upload-msg", "Mengunggah…");
    try {
      const payload = { class_code: classCode, files: [] };
      for (const f of files) {
        payload.files.push({ name: f.name, data: await readAsDataURL(f) });
      }
      const res = await fetch("/upload", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const out = await res.json();
      if (out.ok) {
        msg("upload-msg", `Berhasil upload ${out.count} slide.`, "ok");
        input.value = "";
        await loadManifest();
      } else {
        msg("upload-msg", "Gagal: " + (out.error || "tidak diketahui"), "err");
      }
    } catch (e) {
      msg("upload-msg", "Gagal upload: " + e, "err");
    }
  }

  function readAsDataURL(file) {
    return new Promise((resolve, reject) => {
      const r = new FileReader();
      r.onload = () => resolve(r.result);
      r.onerror = reject;
      r.readAsDataURL(file);
    });
  }

  function renderParticipants(list) {
    const ul = $("participants");
    if (!list.length) { ul.innerHTML = '<li class="muted">–</li>'; return; }
    ul.innerHTML = list.map((u) => `<li><span>${escapeHtml(u)}</span></li>`).join("");
  }

  // ---- Quiz ----
  function onQuizStart(m) {
    currentQuestionId = m.question_id;
    myPick = null;
    if (selectedRole === "participant") {
      $("qp-question").textContent = m.question || "";
      msg("qp-result", "");
      const box = $("qp-choices");
      box.innerHTML = "";
      (m.choices || []).forEach((choice) => {
        const b = document.createElement("button");
        b.textContent = choice;
        b.onclick = () => submitAnswer(choice, b);
        box.appendChild(b);
      });
    } else {
      // Host: reset progress.
      show("host-progress");
      $("prog-answered").textContent = "0";
      $("prog-total").textContent = "0";
      $("prog-bar").style.width = "0%";
      msg("app-msg", "Quiz berjalan…", "ok");
    }
  }

  function submitAnswer(choice, btn) {
    if (myPick !== null) return; // sekali jawab
    myPick = choice;
    send({ action: "submit_answer", question_id: currentQuestionId, answer: choice });
    [...$("qp-choices").children].forEach((b) => { b.disabled = true; });
    btn.classList.add("picked");
    msg("qp-result", "Jawaban terkirim: " + choice, "ok");
  }

  function onProgress(m) {
    $("prog-answered").textContent = m.answered;
    $("prog-total").textContent = m.total;
    const pct = m.total ? Math.round((m.answered / m.total) * 100) : 0;
    $("prog-bar").style.width = pct + "%";
  }

  function onQuizEnd(m) {
    const correct = m.correct_answer;
    if (selectedRole === "participant") {
      [...$("qp-choices").children].forEach((b) => {
        if (b.textContent === correct) b.classList.add("correct");
        else if (b.textContent === myPick) b.classList.add("wrong");
      });
      const stat = (m.answer_stats || {})[myUsername];
      const delta = stat ? stat.score_delta : 0;
      const right = myPick === correct;
      msg("qp-result",
        `Jawaban benar: ${correct}. ` + (right ? `Benar! +${delta} poin` : "Belum tepat."),
        right ? "ok" : "err");
    } else {
      msg("app-msg", `Quiz selesai. Jawaban benar: ${correct}.`, "ok");
    }
  }

  function renderLeaderboard(rankings) {
    const ol = $("leaderboard");
    if (!rankings.length) { ol.innerHTML = '<li class="muted">Belum ada skor</li>'; return; }
    ol.innerHTML = rankings.map((r) =>
      `<li><span>${escapeHtml(r.username || "")}</span>` +
      `<span>${r.score} pts${r.streak ? " · 🔥" + r.streak : ""}</span></li>`
    ).join("");
  }

  function escapeHtml(s) {
    return String(s).replace(/[&<>"']/g, (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  // ---- Wiring tombol ----
  window.addEventListener("DOMContentLoaded", () => {
    $("btn-login").onclick = connectAndLogin;
    $("password").addEventListener("keydown", (e) => { if (e.key === "Enter") connectAndLogin(); });

    $("btn-create").onclick = () =>
      send({ action: "create_class", class_code: $("create-code").value.trim() || null });
    $("btn-join").onclick = () => {
      const code = $("join-code").value.trim();
      if (code) send({ action: "join_class", class_code: code });
    };
    $("btn-prev").onclick = () => send({ action: "slide", direction: "prev" });
    $("btn-next").onclick = () => send({ action: "slide", direction: "next" });
    $("btn-upload").onclick = uploadSlides;
    $("btn-leaderboard").onclick = () => send({ action: "leaderboard" });
    $("btn-launch").onclick = () => {
      const choices = $("q-choices").value.split(",").map((s) => s.trim()).filter(Boolean);
      if (choices.length < 2) { msg("app-msg", "Minimal 2 pilihan.", "err"); return; }
      send({
        action: "launch_quiz",
        question: $("q-text").value.trim(),
        choices,
        correct_answer: $("q-correct").value.trim(),
        duration_sec: parseInt($("q-duration").value, 10) || 20,
      });
    };
  });
})();
