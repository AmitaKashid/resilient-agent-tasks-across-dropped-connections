let controller = null;
let taskId = null;
let lastSeq = 0;

const $ = (id) => document.getElementById(id);
const log = (entry) => {
  const line = typeof entry === "string" ? entry : JSON.stringify(entry, null, 2);
  $("events").textContent += line + "\n\n";
  $("events").scrollTop = $("events").scrollHeight;
};
const setStatus = (value) => { $("status").textContent = value; };
const updateFacts = () => { $("taskId").textContent = taskId || "—"; $("lastSeq").textContent = String(lastSeq); };

function parseSseChunk(buffer, onEvent) {
  const frames = buffer.split("\n\n");
  const rest = frames.pop() || "";
  for (const frame of frames) {
    const data = frame.split("\n").filter(line => line.startsWith("data: ")).map(line => line.slice(6)).join("\n");
    if (!data) continue;
    onEvent(JSON.parse(data));
  }
  return rest;
}

async function readSse(response) {
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    buffer = parseSseChunk(buffer, handleEvent);
  }
}

function handleEvent(event) {
  if (event.task) taskId = event.task.id;
  if (event.seq != null) lastSeq = Math.max(lastSeq, Number(event.seq));
  if (event.statusUpdate) setStatus(event.statusUpdate.status.state);
  if (event.artifactUpdate) setStatus("artifact:" + event.artifactUpdate.artifact.name);
  updateFacts();
  log(event);
}

async function startStream() {
  $("events").textContent = "";
  taskId = null;
  lastSeq = 0;
  updateFacts();
  setStatus("streaming");
  controller = new AbortController();
  const workerUrl = $("workerUrl").value.replace(/\/$/, "");
  const webhookUrl = $("webhookUrl").value;
  const payload = {
    message: { role: "user", parts: [{ kind: "text", text: $("goal").value }] },
    configuration: {
      acceptedOutputModes: ["text/plain", "application/json"],
      pushNotification: { url: webhookUrl, authentication: { scheme: "Bearer" } }
    }
  };
  const response = await fetch(workerUrl + "/message:stream", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    signal: controller.signal
  });
  await readSse(response).catch((err) => log("Stream closed: " + err.message));
}

function disconnect() {
  if (controller) {
    controller.abort();
    setStatus("disconnected");
    log("--- client disconnected; worker task continues server-side ---");
  }
}

async function resubscribe() {
  if (!taskId) return log("No task id yet.");
  setStatus("resubscribing");
  controller = new AbortController();
  const workerUrl = $("workerUrl").value.replace(/\/$/, "");
  const response = await fetch(`${workerUrl}/tasks/${taskId}:subscribe?fromSeq=${lastSeq}`, {
    method: "POST",
    signal: controller.signal
  });
  await readSse(response).catch((err) => log("Resubscribe stream closed: " + err.message));
}

$("startBtn").addEventListener("click", () => startStream().catch(err => log(err.message)));
$("disconnectBtn").addEventListener("click", disconnect);
$("resubscribeBtn").addEventListener("click", () => resubscribe().catch(err => log(err.message)));
updateFacts();
