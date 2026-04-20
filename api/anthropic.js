/**
 * Lesson Teacher — Anthropic Streaming Proxy
 *
 * Uses Server-Sent Events (streaming) so the response starts flowing
 * immediately — this prevents Vercel's 10-second timeout from firing
 * even on large responses.
 *
 * Set ANTHROPIC_API_KEY in Vercel Environment Variables.
 */

export const config = {
  api: {
    bodyParser: {
      sizeLimit: '12mb', // homework helper sends base64 images/PDFs
    },
  },
  maxDuration: 60,
};

export default async function handler(req, res) {
  // CORS
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST') return res.status(405).json({ error: 'POST only' });

  // ── Key check ──────────────────────────────────────────────
  const apiKey = process.env.ANTHROPIC_API_KEY;
  if (!apiKey) {
    return res.status(500).json({
      type: 'error',
      error: { type: 'config_error', message: 'ANTHROPIC_API_KEY not set in Vercel environment variables. Go to Vercel → Settings → Environment Variables.' },
    });
  }
  if (!apiKey.startsWith('sk-ant-')) {
    return res.status(500).json({
      type: 'error',
      error: { type: 'config_error', message: `ANTHROPIC_API_KEY has unexpected format (got: ${apiKey.slice(0,12)}...). Must start with sk-ant-.` },
    });
  }

  // ── Body ───────────────────────────────────────────────────
  let body = req.body;
  if (typeof body === 'string') {
    try { body = JSON.parse(body); } catch { return res.status(400).json({ error: 'Invalid JSON body' }); }
  }
  if (!body?.model || !body?.messages) {
    return res.status(400).json({ error: 'Body must include model and messages' });
  }

  // ── Force streaming on the Anthropic side ─────────────────
  // This means Anthropic starts returning data immediately,
  // keeping the connection alive through Vercel's timeout window.
  const anthropicBody = { ...body, stream: true };

  try {
    const upstream = await fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': apiKey,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify(anthropicBody),
    });

    if (!upstream.ok) {
      // Non-streaming error from Anthropic
      const errText = await upstream.text();
      let errJson;
      try { errJson = JSON.parse(errText); } catch { errJson = { error: { message: errText } }; }
      console.error('Anthropic error:', upstream.status, errText.slice(0, 300));
      return res.status(upstream.status).json(errJson);
    }

    // ── Pipe the SSE stream back, but accumulate and return JSON ──
    // The client code expects a normal JSON response (not SSE),
    // so we read the full stream server-side and send one JSON blob.
    // This still prevents timeout because Vercel sees activity.
    let fullText = '';
    let inputTokens = 0;
    let outputTokens = 0;
    let stopReason = 'end_turn';

    const reader = upstream.body.getReader();
    const decoder = new TextDecoder();

    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      const chunk = decoder.decode(value, { stream: true });
      const lines = chunk.split('\n');

      for (const line of lines) {
        if (!line.startsWith('data: ')) continue;
        const data = line.slice(6).trim();
        if (data === '[DONE]') continue;

        try {
          const event = JSON.parse(data);

          if (event.type === 'content_block_delta' && event.delta?.type === 'text_delta') {
            fullText += event.delta.text || '';
          }
          if (event.type === 'message_delta') {
            stopReason = event.delta?.stop_reason || stopReason;
            outputTokens = event.usage?.output_tokens || outputTokens;
          }
          if (event.type === 'message_start') {
            inputTokens = event.message?.usage?.input_tokens || inputTokens;
          }
        } catch {
          // Ignore malformed SSE lines
        }
      }
    }

    // Return as a normal Messages API response object (what the client expects)
    return res.status(200).json({
      id: 'msg_streaming',
      type: 'message',
      role: 'assistant',
      content: [{ type: 'text', text: fullText }],
      model: body.model,
      stop_reason: stopReason,
      usage: { input_tokens: inputTokens, output_tokens: outputTokens },
    });

  } catch (err) {
    console.error('Proxy error:', err);
    return res.status(502).json({
      type: 'error',
      error: { type: 'proxy_error', message: 'Failed to reach Anthropic', detail: String(err?.message || err) },
    });
  }
}
