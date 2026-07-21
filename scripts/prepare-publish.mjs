import { readFile, writeFile } from "node:fs/promises";

const checkOnly = process.argv.includes("--check");
const packageJsonPath = new URL("../package.json", import.meta.url);
const packageLockPath = new URL("../package-lock.json", import.meta.url);
const readmePath = new URL("../README.md", import.meta.url);
const changelogPath = new URL("../CHANGELOG.md", import.meta.url);

const packageJson = JSON.parse(await readFile(packageJsonPath, "utf8"));
const packageLock = JSON.parse(await readFile(packageLockPath, "utf8"));
const { version } = packageJson;
const readmeVersionPattern = /Published package version: `v[^`]+`/;
const expectedReadmeVersion = `Published package version: \`v${version}\``;

let hasMismatch = false;
const readme = await readFile(readmePath, "utf8");

if (!readmeVersionPattern.test(readme)) {
  throw new Error("README.md is missing the published package version marker.");
}

const updatedReadme = readme.replace(
  readmeVersionPattern,
  expectedReadmeVersion,
);

if (updatedReadme !== readme) {
  if (checkOnly) {
    hasMismatch = true;
    console.error(
      "README package version does not match package.json. Run npm run publish:prepare.",
    );
  } else {
    await writeFile(readmePath, updatedReadme);
    console.log(`Synced README package version to v${version}.`);
  }
}

const changelog = await readFile(changelogPath, "utf8");
const escapedVersion = version.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
const changelogVersionPattern = new RegExp(
  `^## v?${escapedVersion}\\s*$`,
  "m",
);

if (!changelogVersionPattern.test(changelog)) {
  console.error(`CHANGELOG.md is missing an entry for ${version}.`);
  hasMismatch = true;
}

const lockRoot = packageLock.packages?.[""];
if (packageLock.version !== version || lockRoot?.version !== version) {
  console.error(
    `package-lock.json does not match package.json version ${version}. Run npm install --package-lock-only.`,
  );
  hasMismatch = true;
}

if (checkOnly && hasMismatch) {
  process.exitCode = 1;
} else if (!checkOnly && !hasMismatch) {
  console.log(`Publish metadata is ready for v${version}.`);
} else if (!checkOnly) {
  console.error(`Publish metadata for v${version} still has validation errors.`);
  process.exitCode = 1;
}
