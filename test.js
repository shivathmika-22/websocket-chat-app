// Minimal integration test: two clients join a room, one sends, the other receives.
const WebSocket = require("ws");
const { server } = require("./server");
const assert = require("assert");

server.listen(0, async () => {
  const url = `ws://localhost:${server.address().port}`;
  const connect = (username) => new Promise((resolve) => {
    const ws = new WebSocket(url);
    ws.inbox = [];
    ws.on("message", (d) => ws.inbox.push(JSON.parse(d)));
    ws.on("open", () => { ws.send(JSON.stringify({ type: "join", username, room: "test" })); resolve(ws); });
  });
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));

  const a = await connect("alice");
  const b = await connect("bob");
  await wait(100);
  a.send(JSON.stringify({ type: "message", text: "hello bob" }));
  await wait(100);

  assert(b.inbox.some((m) => m.type === "message" && m.message.text === "hello bob" && m.message.user === "alice"), "bob should receive alice's message");
  assert(b.inbox.some((m) => m.type === "presence" && m.users.length === 2), "presence should list both users");

  const dup = await connect("alice");
  await wait(100);
  assert(dup.inbox.some((m) => m.type === "error"), "duplicate username should be rejected");

  console.log("All tests passed");
  process.exit(0);
});
