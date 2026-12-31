/** A task bundle: the files of a `task` node, in the archive that the server
 * stores under the digest of its bytes (task-bundle-v2.json in the core
 * repository). */

import { gzipSync } from "node:zlib";
import { version } from "../package.json";
import { codePointCompare } from "./ir";

export const BUNDLE_FORMAT = "brokoli.task-bundle/v2";

export type TaskBundle = { digest: string; archive: Uint8Array<ArrayBuffer> };

const BLOCK = 512;

export function sha256(data: string | Uint8Array): string {
  return new Bun.CryptoHasher("sha256").update(data).digest("hex");
}

/** One file of a tar archive, without what differs between two builds: owners
 * and times. */
function tarEntry(path: string, body: Uint8Array): Uint8Array[] {
  const header = Buffer.alloc(BLOCK);
  const field = (offset: number, text: string) => header.write(text, offset, "latin1");
  field(0, path);
  field(100, "0000644\0");
  field(108, "0000000\0");
  field(116, "0000000\0");
  field(124, `${body.length.toString(8).padStart(11, "0")}\0`);
  field(136, "00000000000\0");
  field(148, " ".repeat(8)); // the checksum counts its own field as spaces
  field(156, "0");
  field(257, "ustar\x0000");
  const checksum = header.reduce((sum, byte) => sum + byte, 0);
  field(148, `${checksum.toString(8).padStart(6, "0")}\0 `);
  return [header, body, Buffer.alloc((BLOCK - (body.length % BLOCK)) % BLOCK)];
}

/** The bundle of a task for Node.js: `files`, by path, and the exported
 * function of one of them that the server calls. */
export function nodeBundle(
  task: { name: string; interfaceDigest: string; module: string; symbol: string },
  files: Record<string, string>,
): TaskBundle {
  const paths = Object.keys(files).sort(codePointCompare);
  const bodies = new Map(paths.map((path) => [path, Buffer.from(files[path]!)]));
  const sourceDigest = `sha256:${sha256(paths.map((path) => `${path}\0${files[path]}`).join("\0"))}`;
  const manifest = {
    build: { builder: `brokoli-typescript/${version};${BUNDLE_FORMAT}` },
    files: paths.map((path) => ({ path, sha256: sha256(bodies.get(path)!), size: bodies.get(path)!.length })),
    format: BUNDLE_FORMAT,
    interface_digest: task.interfaceDigest,
    name: task.name,
    payloads: [
      {
        arch: "any",
        // Its retries are the ones that the step asks for, as in a code node.
        // The other two classes forbid or condition them.
        effects: "pure",
        entrypoint: { module: task.module, symbol: task.symbol },
        id: "node",
        os: "any",
        payload_digest: sourceDigest,
        runtime: "node",
      },
    ],
    source_digest: sourceDigest,
  };
  const tar = Buffer.concat([
    ...tarEntry("manifest.json", Buffer.from(JSON.stringify(manifest))),
    ...paths.flatMap((path) => tarEntry(path, bodies.get(path)!)),
    Buffer.alloc(2 * BLOCK),
  ]);
  // Stored rather than compressed: another version of the compressor would give
  // the same task another digest, and every pipeline a change.
  const archive = new Uint8Array(gzipSync(tar, { level: 0 }));
  return { digest: `sha256:${sha256(archive)}`, archive };
}
