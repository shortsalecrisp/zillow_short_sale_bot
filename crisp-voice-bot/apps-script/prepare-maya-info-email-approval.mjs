import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { basename, join, resolve } from "node:path";

// Stage only the three reviewed files. No clasp, network, credentials or deployment.
const references = {
  "zz_unified_post.js": "3137baeb285b332b1d414093c64b743dc58d8dd604dd8471eb030c6fd72f1c8d",
  "sms_chatbot.js": "c4f7f080b43391755281d93f08f1d6ce2ea6e4928d7764a40f1944dc893fe958",
  "appsscript.json": "6a965044b938c5797354fd434b561990e78d6b353b53260f40f20ab3961f0f26",
};

export function patchMayaInfoEntrypoints(post, sms) {
  function insert(source, anchor, change) {
    assert.equal(source.split(anchor).length, 2, "Expected one exact Apps Script insertion point");
    return source.replace(anchor, () => anchor + change);
  }
  return {
    post: insert(post, '  var action = payload && payload.action ? String(payload.action).toLowerCase() : "";\n',
      '  var mayaApproval = routeMayaInfoPost_(e, payload, action);\n  if (mayaApproval) return mayaApproval;\n'),
    sms: insert(sms, '    if (action === "approve_info_email") {\n      return htmlOutput_(approvePendingInfoEmail_(params.id));\n    }\n',
      '    if (action === MAYA_INFO_REVIEW_) return reviewMayaInfoApproval_(String(params.id || ""));\n'),
  };
}

async function main(source, output) {
  assert.ok(source && output, "Usage: node prepare-maya-info-email-approval.mjs <v278-source> <new-output-directory>");
  assert.notEqual(resolve(source), resolve(output));
  const original = Object.fromEntries(await Promise.all(Object.entries(references).map(async ([name, digest]) => {
    const contents = await readFile(join(source, name));
    assert.equal(createHash("sha256").update(contents).digest("hex"), digest, name + " differs from exact v278");
    return [name, contents.toString("utf8")];
  })));
  const { post, sms } = patchMayaInfoEntrypoints(original["zz_unified_post.js"], original["sms_chatbot.js"]);
  await mkdir(output, { mode: 0o700 });
  await writeFile(join(output, "zz_unified_post.js"), post, { mode: 0o600, flag: "wx" });
  await writeFile(join(output, "sms_chatbot.js"), sms, { mode: 0o600, flag: "wx" });
  await copyFile(new URL("./maya-info-email-approval.js", import.meta.url), join(output, "maya-info-email-approval.js"));
  console.log("Staged two exact v278 entry-point changes and one new Apps Script file. Nothing was deployed.");
}

if (process.argv[1] && basename(process.argv[1]) === "prepare-maya-info-email-approval.mjs") {
  await main(...process.argv.slice(2));
}
