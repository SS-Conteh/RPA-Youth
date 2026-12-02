/**
 * MOR-IMS Web Push service
 * ─────────────────────────────────────────────────────────────────────────────
 * Delivers notifications to every registered device of the right users — even
 * when the app is closed. Responsibilities:
 *   • decide recipients (delegated to notificationIsForUser)
 *   • compute each recipient's unread badge ONCE (not once per device)
 *   • send with high urgency + 24h TTL, retrying transient failures
 *   • prune dead subscriptions (404/410) and permanently-rejected ones
 *   • record delivery health per device so problems are diagnosable
 */
const webpush = require("web-push");

const TTL_SECONDS = 24 * 60 * 60;
const MAX_ATTEMPTS = 3; // 1 try + 2 retries for transient errors
const CONCURRENCY = 20;
const MAX_CONSECUTIVE_AUTH_FAILURES = 3; // 401/403 → subscription made with another VAPID key

function createPushService({ PushSubscription, User, Notification, notificationIsForUser }) {
  const subject = process.env.VAPID_SUBJECT;
  const publicKey = process.env.VAPID_PUBLIC_KEY;
  const privateKey = process.env.VAPID_PRIVATE_KEY;
  const configured = !!(subject && publicKey && privateKey);

  if (configured) {
    try {
      webpush.setVapidDetails(subject, publicKey, privateKey);
      console.log("🔔 Web Push ready (VAPID configured).");
    } catch (e) {
      console.error("❌ Web Push VAPID configuration is invalid:", e.message);
    }
  } else {
    const missing = ["VAPID_SUBJECT", "VAPID_PUBLIC_KEY", "VAPID_PRIVATE_KEY"].filter(
      (k) => !process.env[k],
    );
    console.warn(`⚠️  Web Push DISABLED — missing env: ${missing.join(", ")}`);
  }

  const homePageFor = (user) =>
    user.role === "Group Leader"
      ? "/group-leader"
      : user.role === "Branch Head Shepherd"
        ? "/branch"
        : ["Head Shepherd", "System Admin"].includes(user.role)
          ? "/"
          : "/member";

  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  async function mapLimit(items, limit, fn) {
    const results = new Array(items.length);
    let next = 0;
    const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
      while (next < items.length) {
        const i = next++;
        try {
          results[i] = await fn(items[i], i);
        } catch (e) {
          results[i] = { ok: false, error: e.message };
        }
      }
    });
    await Promise.all(workers);
    return results;
  }

  /** Unread notifications that apply to this user (badge number). */
  async function unreadCountFor(user) {
    const unread = await Notification.find({
      readBy: { $ne: user._id },
      deletedBy: { $ne: user._id },
    })
      .sort({ createdAt: -1 })
      .limit(200)
      .select("type targetUser targetGroup targetBranch deletedBy")
      .lean();
    return unread.filter((n) => notificationIsForUser(n, user)).length;
  }

  /** Send one payload to one stored subscription. Never throws. */
  async function sendToSubscription(sub, payload) {
    const target = { endpoint: sub.endpoint, keys: sub.keys };
    const body = JSON.stringify(payload);
    let lastError = null;
    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
      try {
        await webpush.sendNotification(target, body, {
          TTL: TTL_SECONDS,
          urgency: "high", // wake a dozing/closed device immediately
        });
        await PushSubscription.updateOne(
          { _id: sub._id },
          { $set: { lastSuccessAt: new Date(), failCount: 0, lastError: null } },
        ).catch(() => {});
        return { ok: true, endpointHost: hostOf(sub.endpoint) };
      } catch (error) {
        lastError = error;
        const code = error.statusCode;
        if (code === 404 || code === 410) {
          // Subscription is gone (app uninstalled / permission revoked / expired).
          await PushSubscription.deleteOne({ _id: sub._id }).catch(() => {});
          return { ok: false, removed: true, statusCode: code, endpointHost: hostOf(sub.endpoint) };
        }
        const transient = !code || code === 429 || code >= 500;
        if (transient && attempt < MAX_ATTEMPTS) {
          const retryAfter = Number(error.headers && error.headers["retry-after"]);
          await sleep(retryAfter > 0 && retryAfter < 10 ? retryAfter * 1000 : 400 * attempt * attempt);
          continue;
        }
        break;
      }
    }

    const code = lastError && lastError.statusCode;
    const failCount = (sub.failCount || 0) + 1;
    const authFailure = code === 401 || code === 403;
    if (authFailure && failCount >= MAX_CONSECUTIVE_AUTH_FAILURES) {
      // Created with a different VAPID key — can never succeed. The device
      // re-subscribes with the right key the next time the app is opened.
      await PushSubscription.deleteOne({ _id: sub._id }).catch(() => {});
    } else {
      await PushSubscription.updateOne(
        { _id: sub._id },
        {
          $set: {
            lastFailureAt: new Date(),
            lastError: `${code || "network"}: ${String(lastError && lastError.message).slice(0, 200)}`,
          },
          $inc: { failCount: 1 },
        },
      ).catch(() => {});
    }
    console.error(
      `Web Push failed (${code || "network"}) via ${hostOf(sub.endpoint)}: ${lastError && lastError.message}`,
    );
    return { ok: false, statusCode: code, error: lastError && lastError.message, endpointHost: hostOf(sub.endpoint) };
  }

  function hostOf(endpoint) {
    try {
      return new URL(endpoint).host;
    } catch (_) {
      return "unknown";
    }
  }

  /** Resolve who must receive this notification. */
  async function resolveRecipients(notification) {
    if (notification.type === "personal") {
      if (!notification.targetUser) {
        console.warn("Skipping personal notification without targetUser:", notification.title);
        return [];
      }
      const only = await User.findOne({
        _id: notification.targetUser,
        approvalStatus: { $ne: "pending" },
      })
        .select("role group branch")
        .lean();
      return only ? [only] : [];
    }
    const users = await User.find({ approvalStatus: { $ne: "pending" } })
      .select("role group branch")
      .lean();
    return users.filter((u) => notificationIsForUser(notification, u));
  }

  /**
   * Push a stored Notification document to all devices of all recipients.
   * Returns { recipients, devices, sent, failed, removed }.
   */
  async function sendPushForNotification(notification) {
    const summary = { recipients: 0, devices: 0, sent: 0, failed: 0, removed: 0 };
    if (!configured) return summary;
    try {
      const recipients = await resolveRecipients(notification);
      summary.recipients = recipients.length;
      if (!recipients.length) return summary;

      const subs = await PushSubscription.find({
        user: { $in: recipients.map((u) => u._id) },
      }).lean();
      summary.devices = subs.length;
      if (!subs.length) return summary;

      const byId = new Map(recipients.map((u) => [String(u._id), u]));

      // Badge once per user who actually has a device.
      const userIds = [...new Set(subs.map((s) => String(s.user)))];
      const badge = new Map();
      await mapLimit(userIds, CONCURRENCY, async (id) => {
        badge.set(id, await unreadCountFor(byId.get(id)));
      });

      const results = await mapLimit(subs, CONCURRENCY, async (sub) => {
        const user = byId.get(String(sub.user));
        return sendToSubscription(sub, {
          id: String(notification._id),
          title: notification.title,
          body: notification.message,
          tag: `mor-${notification._id}`,
          url: `${homePageFor(user)}#notifications`,
          badgeCount: badge.get(String(sub.user)) || 0,
          ts: Date.now(),
        });
      });
      for (const r of results) {
        if (r.ok) summary.sent++;
        else summary.failed++;
        if (r.removed) summary.removed++;
      }
      return summary;
    } catch (error) {
      console.error("Web Push dispatch error:", error.message);
      return summary;
    }
  }

  /** Send a test push to every device of one user; returns per-device results. */
  async function sendTestToUser(user) {
    if (!configured) return { configured: false, devices: [] };
    const subs = await PushSubscription.find({ user: user._id }).lean();
    const count = await unreadCountFor(user).catch(() => 0);
    const results = await mapLimit(subs, CONCURRENCY, (sub) =>
      sendToSubscription(sub, {
        id: "test",
        title: "🔔 MOR-IMS test notification",
        body: "Device notifications are working — you can close the app now.",
        tag: `mor-test-${Date.now()}`,
        url: `${homePageFor(user)}#notifications`,
        badgeCount: count,
        ts: Date.now(),
      }),
    );
    return { configured: true, devices: results };
  }

  return {
    configured,
    publicKey,
    sendPushForNotification,
    sendTestToUser,
    homePageFor,
  };
}

module.exports = { createPushService };
