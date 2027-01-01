const STORAGE_KEY = "captured_tokens_v1";
const OMS_BASE_URL = "http://127.0.0.1:8765";

let omsAccounts = [];
let serverOnline = false;
let capturedList = [];

function showToast(msg, type = "ok") {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.className = `toast ${type === "ok" ? "toast-ok" : "toast-err"}`;
  el.classList.remove("hidden");
  clearTimeout(showToast._timer);
  showToast._timer = setTimeout(() => el.classList.add("hidden"), 4500);
}

function formatExpiry(expSec) {
  if (!expSec) {
    return { text: "زمان انقضا نامشخص", cls: "pill-muted", expired: false };
  }
  const nowSec = Math.floor(Date.now() / 1000);
  const diff = expSec - nowSec;
  const dt = new Date(expSec * 1000);
  const hh = String(dt.getHours()).padStart(2, "0");
  const mm = String(dt.getMinutes()).padStart(2, "0");

  if (diff <= 0) {
    return { text: `منقضی شده (${hh}:${mm})`, cls: "pill-err", expired: true };
  }
  const hours = Math.floor(diff / 3600);
  const mins = Math.floor((diff % 3600) / 60);
  const rem = hours > 0 ? `${hours} ساعت و ${mins} دقیقه` : `${mins} دقیقه`;
  const cls = diff < 3600 ? "pill-warn" : "pill-ok";
  return { text: `معتبر تا ${hh}:${mm} (${rem})`, cls, expired: false };
}

async function fetchOmsState() {
  const statusEl = document.getElementById("serverStatus");
  const warnEl = document.getElementById("serverWarning");
  try {
    const res = await fetch(`${OMS_BASE_URL}/api/state`, { cache: "no-store" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    omsAccounts = Array.isArray(data.accounts) ? data.accounts : [];
    serverOnline = true;
    statusEl.textContent = `متصل به سرور (${omsAccounts.length} اکانت)`;
    statusEl.className = "pill pill-ok";
    warnEl.classList.add("hidden");
  } catch {
    omsAccounts = [];
    serverOnline = false;
    statusEl.textContent = "عدم اتصال به 127.0.0.1:8765";
    statusEl.className = "pill pill-err";
    warnEl.classList.remove("hidden");
  }
}

function guessBestAccountId(tokenItem) {
  const sameBroker = omsAccounts.filter(
    (a) => String(a.broker || "").toLowerCase() === tokenItem.broker
  );
  if (sameBroker.length === 1) return sameBroker[0].id;
  if (sameBroker.length > 1 && tokenItem.owner) {
    const firstWord = tokenItem.owner.split(/\s+/)[0];
    const byName = sameBroker.find((a) => String(a.name || "").includes(firstWord));
    if (byName) return byName.id;
    return sameBroker[0].id;
  }
  return omsAccounts[0]?.id || "";
}

async function sendTokenToAccount(tokenItem, accountId) {
  if (!serverOnline) {
    throw new Error("اتصال به سرور 127.0.0.1:8765 برقرار نیست.");
  }
  if (!accountId) {
    throw new Error("اکانت مقصد انتخاب نشده است.");
  }
  const res = await fetch(`${OMS_BASE_URL}/api/accounts/update`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      id: accountId,
      raw_curl: tokenItem.token,
      token_only: true
    })
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.ok === false) {
    throw new Error(data.error || `خطای سرور (HTTP ${res.status})`);
  }
  return data;
}

function renderTokens() {
  const container = document.getElementById("tokensContainer");
  const emptyEl = document.getElementById("emptyState");
  const syncAllBtn = document.getElementById("syncAllBtn");

  container.innerHTML = "";
  if (capturedList.length === 0) {
    emptyEl.classList.remove("hidden");
    syncAllBtn.disabled = true;
    return;
  }
  emptyEl.classList.add("hidden");

  let validMatchedCount = 0;

  for (const item of capturedList) {
    const expInfo = formatExpiry(item.exp);
    const card = document.createElement("div");
    card.className = "card";

    const top = document.createElement("div");
    top.className = "card-top";

    const badge = document.createElement("span");
    badge.className = `broker-badge ${item.broker === "farabi" ? "broker-farabi" : "broker-mofid"}`;
    badge.textContent = item.broker_label || item.broker;

    const expPill = document.createElement("span");
    expPill.className = `pill ${expInfo.cls}`;
    expPill.textContent = expInfo.text;

    top.append(badge, expPill);

    const meta = document.createElement("div");
    meta.className = "meta-row";
    const ownerEl = document.createElement("span");
    ownerEl.className = "owner-name";
    ownerEl.textContent = item.owner || "کاربر لاگین‌شده";
    meta.appendChild(ownerEl);

    const actions = document.createElement("div");
    actions.className = "card-actions";

    const select = document.createElement("select");
    select.className = "account-select";
    select.dataset.tokenKey = item.key;

    if (omsAccounts.length === 0) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = "اکانتی بارگذاری نشد";
      select.appendChild(opt);
      select.disabled = true;
    } else {
      const bestId = guessBestAccountId(item);
      for (const acc of omsAccounts) {
        const opt = document.createElement("option");
        opt.value = acc.id;
        opt.textContent = acc.name;
        if (acc.id === bestId) opt.selected = true;
        select.appendChild(opt);
      }
    }

    const sendBtn = document.createElement("button");
    sendBtn.type = "button";
    sendBtn.className = "btn btn-sm";
    sendBtn.textContent = "ارسال توکن";
    sendBtn.disabled = !serverOnline || expInfo.expired || omsAccounts.length === 0;

    if (!sendBtn.disabled) validMatchedCount += 1;

    sendBtn.addEventListener("click", async () => {
      sendBtn.disabled = true;
      const oldText = sendBtn.textContent;
      sendBtn.textContent = "در حال ارسال...";
      try {
        await sendTokenToAccount(item, select.value);
        const accName = select.options[select.selectedIndex]?.textContent || "";
        showToast(`توکن «${accName}» با موفقیت آپدیت شد.`, "ok");
      } catch (err) {
        showToast(err.message || "خطا در ارسال توکن", "err");
      } finally {
        sendBtn.textContent = oldText;
        sendBtn.disabled = !serverOnline || expInfo.expired || omsAccounts.length === 0;
      }
    });

    actions.append(select, sendBtn);
    card.append(top, meta, actions);
    container.appendChild(card);
  }

  syncAllBtn.disabled = !serverOnline || validMatchedCount === 0;
}

async function loadAll() {
  await fetchOmsState();
  const data = await chrome.storage.local.get(STORAGE_KEY);
  const map = data[STORAGE_KEY] || {};
  capturedList = Object.values(map).sort((a, b) => (b.captured_at || 0) - (a.captured_at || 0));
  renderTokens();
  await chrome.runtime.sendMessage({ type: "REFRESH_BADGE" }).catch(() => {});
}

document.getElementById("refreshBtn").addEventListener("click", () => {
  void loadAll();
});

document.getElementById("syncAllBtn").addEventListener("click", async () => {
  const btn = document.getElementById("syncAllBtn");
  btn.disabled = true;
  const oldText = btn.textContent;
  btn.textContent = "در حال ارسال...";

  const nowSec = Math.floor(Date.now() / 1000);
  const selects = document.querySelectorAll(".account-select");
  const selectByKey = {};
  selects.forEach((s) => {
    selectByKey[s.dataset.tokenKey] = s.value;
  });

  let okCount = 0;
  const errors = [];

  for (const item of capturedList) {
    if (item.exp && item.exp <= nowSec) continue;
    const accId = selectByKey[item.key];
    if (!accId) continue;
    try {
      await sendTokenToAccount(item, accId);
      okCount += 1;
    } catch (err) {
      errors.push(`${item.broker_label}: ${err.message}`);
    }
  }

  if (errors.length === 0 && okCount > 0) {
    showToast(`${okCount} توکن با موفقیت روی سرور سرخطی آپدیت شد.`, "ok");
  } else if (okCount > 0) {
    showToast(`${okCount} موفق | خطا: ${errors.join(" ، ")}`, "err");
  } else {
    showToast(errors.join(" ، ") || "توکن معتبری برای ارسال وجود نداشت.", "err");
  }

  btn.textContent = oldText;
  await loadAll();
});

document.getElementById("openPanelBtn").addEventListener("click", () => {
  chrome.tabs.create({ url: OMS_BASE_URL });
});

document.getElementById("clearBtn").addEventListener("click", async () => {
  await chrome.runtime.sendMessage({ type: "CLEAR_TOKENS" });
  showToast("لیست توکن‌ها پاک شد.", "ok");
  await loadAll();
});

void loadAll();
