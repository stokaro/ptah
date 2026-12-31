const assert = require("node:assert/strict");
const Module = require("node:module");
const { test } = require("node:test");

// The extension loads two modules that exist only inside VS Code. The stubs record
// what it asks of them.
function load({ isTrusted, path = "ptah-ls" }) {
  const state = { isTrusted, path, trust: [], configuration: [], clients: [] };
  const workspace = {
    get isTrusted() {
      return state.isTrusted;
    },
    getConfiguration: () => ({ get: () => state.path }),
    onDidGrantWorkspaceTrust: (listener) => state.trust.push(listener),
    onDidChangeConfiguration: (listener) => state.configuration.push(listener)
  };
  class LanguageClient {
    constructor(_id, _name, server) {
      this.command = server.command;
      this.running = false;
      state.clients.push(this);
    }
    async start() {
      if (this.command === "missing") {
        throw new Error("spawn missing ENOENT");
      }
      this.running = true;
    }
    async stop() {
      if (!this.running) {
        throw new Error("Client is not running");
      }
      this.running = false;
    }
  }
  const original = Module._load;
  Module._load = (request, ...rest) => {
    if (request === "vscode") return { workspace };
    if (request === "vscode-languageclient/node") return { LanguageClient };
    return original(request, ...rest);
  };
  try {
    const file = require.resolve("./extension.js");
    delete require.cache[file];
    state.extension = require(file);
  } finally {
    Module._load = original;
  }
  return state;
}

const running = (state) => state.clients.filter((client) => client.running).map((client) => client.command);
const changed = (setting) => ({ affectsConfiguration: (name) => name === setting });

test("a trusted workspace starts the server at once", async () => {
  const state = load({ isTrusted: true });
  await state.extension.activate({ subscriptions: [] });
  assert.deepEqual(running(state), ["ptah-ls"]);
});

test("a workspace that is trusted later starts the server then", async () => {
  const state = load({ isTrusted: false });
  await state.extension.activate({ subscriptions: [] });
  assert.deepEqual(state.clients, []);

  state.isTrusted = true;
  await state.trust[0]();

  assert.deepEqual(running(state), ["ptah-ls"]);
});

test("a changed path restarts the server", async () => {
  const state = load({ isTrusted: true });
  await state.extension.activate({ subscriptions: [] });

  state.path = "/opt/ptah-ls";
  await state.configuration[0](changed("ptah.languageServer.path"));

  assert.deepEqual(running(state), ["/opt/ptah-ls"]);
});

test("a corrected path starts the server after a failed start", async () => {
  const state = load({ isTrusted: true, path: "missing" });
  await assert.rejects(state.extension.activate({ subscriptions: [] }), /ENOENT/);

  state.path = "/opt/ptah-ls";
  await state.configuration[0](changed("ptah.languageServer.path"));

  assert.deepEqual(running(state), ["/opt/ptah-ls"]);
});

test("another setting and an untrusted workspace start nothing", async () => {
  const trusted = load({ isTrusted: true });
  await trusted.extension.activate({ subscriptions: [] });
  await trusted.configuration[0](changed("editor.fontSize"));
  assert.equal(trusted.clients.length, 1);

  const untrusted = load({ isTrusted: false });
  await untrusted.extension.activate({ subscriptions: [] });
  await untrusted.configuration[0](changed("ptah.languageServer.path"));
  assert.deepEqual(untrusted.clients, []);
});

test("two changes in a row leave one server, and deactivate stops it", async () => {
  const state = load({ isTrusted: true });
  await state.extension.activate({ subscriptions: [] });
  state.path = "one";
  const first = state.configuration[0](changed("ptah.languageServer.path"));
  state.path = "two";
  const second = state.configuration[0](changed("ptah.languageServer.path"));
  await Promise.all([first, second]);
  assert.deepEqual(running(state), ["two"]);

  await state.extension.deactivate();
  assert.deepEqual(running(state), []);
});
