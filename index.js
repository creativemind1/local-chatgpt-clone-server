import express from 'express';
import cors from 'cors';
import db from './db.js';

const app = express();
app.use(cors());
app.use(express.json());

const OLLAMA_URL = 'http://localhost:11434/api/chat';
const MODEL = 'mistral';

// ---------- Conversation history routes ----------

// List all conversations (for sidebar)
app.get('/api/conversations', (req, res) => {
  const rows = db.prepare(
    'SELECT id, title, created_at FROM conversations ORDER BY created_at DESC'
  ).all();
  res.json(rows);
});

// Get all messages for a single conversation
app.get('/api/conversations/:id/messages', (req, res) => {
  const rows = db.prepare(
    'SELECT id, role, content, created_at FROM messages WHERE conversation_id = ? ORDER BY id ASC'
  ).all(req.params.id);
  res.json(rows);
});

// Create a new conversation
app.post('/api/conversations', (req, res) => {
  const result = db.prepare(
    `INSERT INTO conversations (title) VALUES (?)`
  ).run(req.body.title || 'New Chat');
  res.json({ id: result.lastInsertRowid, title: req.body.title || 'New Chat' });
});

// Delete a conversation
app.delete('/api/conversations/:id', (req, res) => {
  db.prepare('DELETE FROM conversations WHERE id = ?').run(req.params.id);
  res.json({ ok: true });
});

// ---------- The core streaming endpoint ----------

app.post('/api/chat/:conversationId/stream', async (req, res) => {
  const { conversationId } = req.params;
  const { message } = req.body; // the new user message (string)

  if (!message) {
    return res.status(400).json({ error: 'message is required' });
  }

  // 1. Save the user's message immediately - no reason to wait for the model.
  db.prepare(
    'INSERT INTO messages (conversation_id, role, content) VALUES (?, ?, ?)'
  ).run(conversationId, 'user', message);

  // 2. Pull full history for this conversation so the model has context.
  //    Ollama's /api/chat expects a messages array, same shape as OpenAI's.
  const history = db.prepare(
    'SELECT role, content FROM messages WHERE conversation_id = ? ORDER BY id ASC'
  ).all(conversationId);

  // 3. Set up the response as a streaming SSE-style connection to the browser.
  //    We're using plain chunked HTTP with a custom event format - simpler
  //    than real SSE headers/reconnection semantics, which we don't need here.
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  let fullAssistantReply = '';

  try {
    // 4. Call Ollama with stream: true. This fetch's response.body is itself
    //    a stream we read chunk by chunk.
    const ollamaResponse = await fetch(OLLAMA_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: MODEL,
        messages: history,
        stream: true,
      }),
    });

    if (!ollamaResponse.ok || !ollamaResponse.body) {
      throw new Error(`Ollama responded with status ${ollamaResponse.status}`);
    }

    // 5. Read Ollama's NDJSON stream. Node's fetch gives us a web ReadableStream;
    //    we need a reader + manual buffering because chunk boundaries don't
    //    line up with JSON-object boundaries or newlines reliably.
    const reader = ollamaResponse.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';

    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });

      // Ollama sends one JSON object per line. Split on newlines, but keep
      // any trailing partial line in the buffer for the next chunk.
      const lines = buffer.split('\n');
      buffer = lines.pop(); // last element may be incomplete - hold it

      for (const line of lines) {
        if (!line.trim()) continue;

        const parsed = JSON.parse(line);
        const token = parsed.message?.content || '';

        if (token) {
          fullAssistantReply += token;
          // Forward this token to the browser immediately as an SSE event.
          res.write(`data: ${JSON.stringify({ token })}\n\n`);
        }

        if (parsed.done) {
          // Tell the frontend the stream is finished.
          res.write(`data: ${JSON.stringify({ done: true })}\n\n`);
        }
      }
    }

    // 6. Now that streaming is fully done, save the complete assistant reply.
    //    (Simpler than writing partial content to DB on every token.)
    db.prepare(
      'INSERT INTO messages (conversation_id, role, content) VALUES (?, ?, ?)'
    ).run(conversationId, 'assistant', fullAssistantReply);

    res.end();
  } catch (err) {
    console.error('Streaming error:', err.message);
    res.write(`data: ${JSON.stringify({ error: err.message })}\n\n`);
    res.end();
  }
});

const PORT = 3001;
app.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
  console.log(`Make sure 'ollama serve' is running and 'mistral' is pulled.`);
});
