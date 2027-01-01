const STORAGE_KEY = "captured_tokens_v1";

const WATCHED_URLS = [
  "https://mofidonline.com/*",
  "https://*.mofidonline.com/*",
  "https://*.easytrader.ir/*",
  "https://gateway.farabixo.com/*",
  "https://*.farabixo.com/*",
  "https://*.irfarabi.com/*"
];

function detectBroker(url) {
  const u = (url || "").toLowerCase();
  if (u.includes("mofidonline.com") || u.includes("easytrader.ir")) {
    return {
      broker: "mofid",
      broker_label: u.includes("easytrader.ir") ? "مفید (ایزی‌تریدر)" : "مفید (مفید آنلاین)"
    };
  }
  if (u.includes("farabixo.com") || u.includes("irfarabi.com")) {
    return {
      broker: "farabi",
      broker_label: "فارابی (فارابیکسو)"
    };
  }
  return null;
}

function decodeJwtPayload(bearerToken) {
  try {
    const raw = bearerToken.replace(/^Bearer\s+/i, "").trim();
    const parts = raw.split(".");
    if (parts.length < 2) return null;
    let b64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    while (b64.length % 4 !== 0) b64 += "=";
    const binStr = atob(b64);
    const bytes = new Uint8Array(binStr.length);
    for (let i = 0; i < binStr.length; i++) {
      bytes[i] = binStr.charCodeAt(i);
    }
    const jsonStr = new TextDecoder("utf-8").decode(bytes);
    return JSON.parse(jsonStr);
  } catch {
    return null;
  }
}

function extractOwnerInfo(claims) {
  if (!claims || typeof claims !== "object") {
    return { owner: "", nationalId: "", sub: "" };
  }
  const owner =
    claims.display_name ||
    claims.user_title ||
    claims.name ||
    [claims.firstname, claims.lastname].filter(Boolean).join(" ") ||
    claims.given_name ||
    claims.user_name ||
    "";
  const nationalId = String(claims.national_id || claims.national_code || "").trim();
  const sub = String(claims.sub || claims.user_id || nationalId || "").trim();
  return { owner: String(owner).trim(), nationalId, sub };
}

async function updateBadgeFromStorage() {
  try {
    const data = await chrome.storage.local.get(STORAGE_KEY);
    const tokens = data[STORAGE_KEY] || {};
    const nowSec = Math.floor(Date.now() / 1000);
    const validCount = Object.values(tokens).filter(
      (item) => item && item.token && (!item.exp || item.exp > nowSec)
    ).length;

    await chrome.action.setBadgeText({ text: validCount > 0 ? String(validCount) : "" });
    if (validCount > 0) {
      await chrome.action.setBadgeBackgroundColor({ color: "#16a34a" });
    }
  } catch {
    // Ignore badge errors
  }
}

async function handleCapturedHeader(url, authValue) {
  const brokerInfo = detectBroker(url);
  if (!brokerInfo) return;

  const trimmed = String(authValue || "").trim();
  if (!/^Bearer\s+eyJ/i.test(trimmed)) return;

  const claims = decodeJwtPayload(trimmed);
  const exp = claims && typeof claims.exp === "number" ? claims.exp : null;
  const nowSec = Math.floor(Date.now() / 1000);
  if (exp && exp <= nowSec) return;

  const { owner, nationalId, sub } = extractOwnerInfo(claims);
  const key = `${brokerInfo.broker}:${sub || "default"}`;

  const stored = await chrome.storage.local.get(STORAGE_KEY);
  const tokens = stored[STORAGE_KEY] || {};
  const existing = tokens[key];

  // Skip storage write if the exact same token was already captured
  if (existing && existing.token === trimmed) {
    return;
  }

  tokens[key] = {
    key,
    broker: brokerInfo.broker,
    broker_label: brokerInfo.broker_label,
    owner,
    national_id: nationalId,
    exp,
    captured_at: Date.now(),
    source_url: url,
    token: trimmed
  };

  await chrome.storage.local.set({ [STORAGE_KEY]: tokens });
  await updateBadgeFromStorage();
}

chrome.webRequest.onSendHeaders.addListener(
  (details) => {
    if (!details || !details.requestHeaders || !details.url) return;
    const authHeader = details.requestHeaders.find(
      (h) => h.name && h.name.toLowerCase() === "authorization" && h.value
    );
    if (authHeader) {
      void handleCapturedHeader(details.url, authHeader.value);
    }
  },
  { urls: WATCHED_URLS },
  ["requestHeaders", "extraHeaders"]
);

chrome.runtime.onInstalled.addListener(() => {
  void updateBadgeFromStorage();
});

chrome.runtime.onStartup.addListener(() => {
  void updateBadgeFromStorage();
});

chrome.runtime.onMessage.addListener((message, _sender, sendResponse) => {
  (async () => {
    if (message?.type === "REFRESH_BADGE") {
      await updateBadgeFromStorage();
      sendResponse({ ok: true });
      return;
    }
    if (message?.type === "CLEAR_TOKENS") {
      await chrome.storage.local.remove(STORAGE_KEY);
      await updateBadgeFromStorage();
      sendResponse({ ok: true });
      return;
    }
    sendResponse({ ok: false, error: "Unknown message type" });
  })();
  return true;
});
