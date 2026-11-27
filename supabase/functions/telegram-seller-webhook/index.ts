// Supabase Edge Function: telegram-seller-webhook
// Handles Telegram inline keyboard callback queries (approve:<seller_id> / block:<seller_id>)
// and upserts seller status into public.sellers via Supabase REST API (service_role).

interface TelegramMessageEntity {
  type: string;
  offset: number;
  length: number;
  url?: string;
  user?: Record<string, unknown>;
  language?: string;
  custom_emoji_id?: string;
}

interface TelegramMessage {
  message_id: number;
  chat?: {
    id: number | string;
  };
  text?: string;
  entities?: TelegramMessageEntity[];
}

interface TelegramCallbackQuery {
  id: string;
  data?: string;
  message?: TelegramMessage;
}

interface TelegramUpdate {
  update_id?: number;
  callback_query?: TelegramCallbackQuery;
}

function jsonResponse(body: Record<string, unknown>, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function timingSafeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const aBytes = enc.encode(a);
  const bBytes = enc.encode(b);
  if (aBytes.length !== bBytes.length) {
    return false;
  }
  let diff = 0;
  for (let i = 0; i < aBytes.length; i++) {
    diff |= aBytes[i] ^ bBytes[i];
  }
  return diff === 0;
}

async function callTelegramApi(
  token: string,
  method: string,
  payload: Record<string, unknown>,
): Promise<{ ok: boolean; status: number; description?: string }> {
  try {
    const res = await fetch(`https://api.telegram.org/bot${token}/${method}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await res.json().catch(() => null);
    const ok = Boolean(res.ok && data?.ok);
    if (!ok) {
      console.warn(
        `Telegram API ${method} failed (HTTP ${res.status}): ${data?.description ?? "unknown error"}`,
      );
    }
    return { ok, status: res.status, description: data?.description };
  } catch (err) {
    console.warn(`Telegram API ${method} network error:`, err);
    return { ok: false, status: 0, description: String(err) };
  }
}

Deno.serve(async (req: Request): Promise<Response> => {
  if (req.method !== "POST") {
    return jsonResponse({ ok: false, error: "Method not allowed" }, 405);
  }

  const webhookSecret = (Deno.env.get("TELEGRAM_WEBHOOK_SECRET") ?? "").trim();
  if (webhookSecret) {
    const incomingSecret = req.headers.get("x-telegram-bot-api-secret-token") ?? "";
    if (!timingSafeEqual(incomingSecret, webhookSecret)) {
      return jsonResponse({ ok: false, error: "Unauthorized" }, 401);
    }
  }

  let update: TelegramUpdate;
  try {
    update = await req.json();
  } catch {
    return jsonResponse({ ok: false, error: "Invalid JSON payload" }, 400);
  }

  const callbackQuery = update?.callback_query;
  if (!callbackQuery) {
    return jsonResponse({ ok: true });
  }

  const telegramToken = (Deno.env.get("TELEGRAM_TOKEN") ?? "").trim();
  const allowedChatId = (Deno.env.get("TELEGRAM_CHAT_ID") ?? "").trim();

  // Verify chat ID if TELEGRAM_CHAT_ID is configured
  if (allowedChatId) {
    const incomingChatId = callbackQuery.message?.chat?.id;
    if (
      incomingChatId === undefined ||
      incomingChatId === null ||
      String(incomingChatId).trim() !== allowedChatId
    ) {
      if (telegramToken && callbackQuery.id) {
        await callTelegramApi(telegramToken, "answerCallbackQuery", {
          callback_query_id: callbackQuery.id,
          text: "⛔ Yetkisiz sohbet",
          show_alert: true,
        });
      }
      return jsonResponse({ ok: true, ignored: "unauthorized_chat" });
    }
  }

  // Parse callback_query.data: "approve:<seller_id>" or "block:<seller_id>"
  const data = typeof callbackQuery.data === "string" ? callbackQuery.data : "";
  const sepIndex = data.indexOf(":");
  if (sepIndex <= 0) {
    return jsonResponse({ ok: true });
  }

  const action = data.slice(0, sepIndex).trim().toLowerCase();
  const rawSeller = data.slice(sepIndex + 1);
  const sellerId = rawSeller.trim().toLowerCase();

  let status: "approved" | "blocked";
  let statusLabel: string;

  if (action === "approve") {
    status = "approved";
    statusLabel = "✅ Satıcı onaylandı";
  } else if (action === "block") {
    status = "blocked";
    statusLabel = "🚫 Satıcı engellendi";
  } else {
    return jsonResponse({ ok: true });
  }

  if (!sellerId) {
    return jsonResponse({ ok: true });
  }

  const supabaseUrl = (Deno.env.get("SUPABASE_URL") ?? "").replace(/\/+$/, "");
  const serviceRoleKey = (Deno.env.get("SUPABASE_SERVICE_ROLE_KEY") ?? "").trim();

  if (!supabaseUrl || !serviceRoleKey) {
    console.error("Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY environment variables.");
    if (telegramToken && callbackQuery.id) {
      await callTelegramApi(telegramToken, "answerCallbackQuery", {
        callback_query_id: callbackQuery.id,
        text: "❌ Sunucu yapılandırma hatası",
        show_alert: true,
      });
    }
    return jsonResponse({ ok: false, error: "Server configuration error" }, 500);
  }

  // Upsert seller status into public.sellers
  try {
    const upsertRes = await fetch(
      `${supabaseUrl}/rest/v1/sellers?on_conflict=seller_id`,
      {
        method: "POST",
        headers: {
          apikey: serviceRoleKey,
          Authorization: `Bearer ${serviceRoleKey}`,
          "Content-Type": "application/json",
          Prefer: "resolution=merge-duplicates,return=minimal",
        },
        body: JSON.stringify({ seller_id: sellerId, status }),
      },
    );

    if (!upsertRes.ok) {
      const errText = await upsertRes.text().catch(() => "");
      console.error(`Supabase sellers upsert failed (HTTP ${upsertRes.status}): ${errText}`);
      if (telegramToken && callbackQuery.id) {
        await callTelegramApi(telegramToken, "answerCallbackQuery", {
          callback_query_id: callbackQuery.id,
          text: "❌ Veritabanı hatası oluştu",
          show_alert: true,
        });
      }
      return jsonResponse({ ok: false, error: "Database upsert failed" }, 500);
    }
  } catch (err) {
    console.error("Supabase sellers upsert network error:", err);
    if (telegramToken && callbackQuery.id) {
      await callTelegramApi(telegramToken, "answerCallbackQuery", {
        callback_query_id: callbackQuery.id,
        text: "❌ Veritabanı bağlantı hatası",
        show_alert: true,
      });
    }
    return jsonResponse({ ok: false, error: "Database request error" }, 500);
  }

  // Acknowledge callback query and update original Telegram message
  if (telegramToken) {
    if (callbackQuery.id) {
      await callTelegramApi(telegramToken, "answerCallbackQuery", {
        callback_query_id: callbackQuery.id,
        text: statusLabel,
      });
    }

    const msg = callbackQuery.message;
    const chatId = msg?.chat?.id;
    const messageId = msg?.message_id;

    if (chatId !== undefined && chatId !== null && messageId !== undefined && messageId !== null) {
      const origText = typeof msg?.text === "string" ? msg.text : "";
      const origEntities = Array.isArray(msg?.entities) ? msg.entities : undefined;

      let edited = false;
      if (origText) {
        const editPayload: Record<string, unknown> = {
          chat_id: chatId,
          message_id: messageId,
          text: `${origText}\n\n${statusLabel}`,
          reply_markup: { inline_keyboard: [] },
        };
        if (origEntities && origEntities.length > 0) {
          editPayload.entities = origEntities;
        }
        const editRes = await callTelegramApi(telegramToken, "editMessageText", editPayload);
        edited = editRes.ok;
      }

      if (!edited) {
        await callTelegramApi(telegramToken, "editMessageReplyMarkup", {
          chat_id: chatId,
          message_id: messageId,
          reply_markup: { inline_keyboard: [] },
        });
      }
    }
  }

  return jsonResponse({ ok: true, seller_id: sellerId, status });
});
