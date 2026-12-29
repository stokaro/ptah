// Each action invocation owns a comment and a check. Keep unnamed runs
// compatible with existing comments and branch protection rules.
module.exports = function unit() {
  const name = process.env.PTAH_UNIT_NAME || "";
  if (name && !/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}$/.test(name)) {
    throw new Error("Use up to 80 letters, digits, dots, underscores or dashes for name. Start with a letter or digit.");
  }
  return {
    marker: name
      ? `<!-- ptah-action-comment:${Buffer.from(name).toString("hex")} -->`
      : "<!-- ptah-action-comment -->",
    suffix: name ? ` (${name})` : "",
  };
};
