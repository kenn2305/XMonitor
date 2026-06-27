// Lấy cookie auth_token + ct0 của X (đang đăng nhập) qua chrome.cookies API.
// chrome.cookies đọc được cả cookie HttpOnly (auth_token) — document.cookie thì không.

async function getCookie(name) {
  // Thử cả x.com lẫn twitter.com (X dùng cả 2 domain tuỳ thời điểm).
  for (const url of ["https://x.com/", "https://twitter.com/"]) {
    try {
      const c = await chrome.cookies.get({ url, name });
      if (c && c.value) return c.value;
    } catch (e) { /* bỏ qua, thử url tiếp theo */ }
  }
  return null;
}

function setStatus(msg, cls) {
  const el = document.getElementById("status");
  el.textContent = msg;
  el.className = cls || "";
}

async function copy(text, label) {
  if (!text) { setStatus("Chưa có giá trị để copy.", "err"); return; }
  try {
    await navigator.clipboard.writeText(text);
    setStatus("✓ Đã copy " + label, "ok");
  } catch (e) {
    setStatus("Copy lỗi: " + e.message, "err");
  }
}

let AUTH = null, CT0 = null;

async function load() {
  AUTH = await getCookie("auth_token");
  CT0 = await getCookie("ct0");
  document.getElementById("auth_token").textContent = AUTH || "(không thấy — bạn đã đăng nhập X chưa?)";
  document.getElementById("ct0").textContent = CT0 || "(không thấy — bạn đã đăng nhập X chưa?)";
  if (!AUTH || !CT0) {
    setStatus("Thiếu cookie. Mở tab x.com đã đăng nhập rồi bấm lại.", "err");
  }
}

function jsonPayload() {
  return JSON.stringify({ auth_token: AUTH || "", ct0: CT0 || "" });
}

document.getElementById("copyJson").addEventListener("click", () =>
  copy(jsonPayload(), "JSON cookie"));
document.getElementById("copyAuth").addEventListener("click", () =>
  copy(AUTH, "auth_token"));
document.getElementById("copyCt0").addEventListener("click", () =>
  copy(CT0, "ct0"));

load();
