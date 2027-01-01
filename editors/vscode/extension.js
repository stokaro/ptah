const vscode = require("vscode");
const { LanguageClient } = require("vscode-languageclient/node");

const PATH_SETTING = "ptah.languageServer.path";

let client;
// Every start and stop waits for the one before it, so two changes of the setting
// in a row cannot leave two servers running.
let pending = Promise.resolve();

function serialized(action) {
  pending = pending.then(action, action);
  return pending;
}

async function start() {
  const config = vscode.workspace.getConfiguration("ptah");
  const command = config.get("languageServer.path", "ptah-ls");
  client = new LanguageClient(
    "ptahAnnotations",
    "Ptah Annotations",
    {
      command,
      args: [],
      options: {}
    },
    {
      documentSelector: [{ scheme: "file", language: "go" }]
    }
  );
  await client.start();
}

async function stop() {
  const running = client;
  client = undefined;
  if (running) {
    await running.stop();
  }
}

async function restart() {
  // A server that did not start cannot be stopped, and a corrected path has to
  // start one all the same.
  await stop().catch(() => undefined);
  await start();
}

// VS Code activates an extension once in a session, in Restricted Mode too. The
// server therefore starts now in a trusted workspace, and otherwise when the user
// grants trust.
async function activate(context) {
  context.subscriptions.push(
    vscode.workspace.onDidChangeConfiguration((event) => {
      if (vscode.workspace.isTrusted && event.affectsConfiguration(PATH_SETTING)) {
        return serialized(restart);
      }
      return undefined;
    })
  );
  if (vscode.workspace.isTrusted) {
    await serialized(start);
    return;
  }
  context.subscriptions.push(
    vscode.workspace.onDidGrantWorkspaceTrust(() => serialized(restart))
  );
}

function deactivate() {
  return serialized(stop);
}

module.exports = {
  activate,
  deactivate
};
