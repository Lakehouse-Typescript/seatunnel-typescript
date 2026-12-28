import { randomUUID } from 'node:crypto';
import { constants, type BigIntStats } from 'node:fs';
import {
  access,
  copyFile,
  link,
  lstat,
  mkdir,
  open,
  readdir,
  rename,
  rm,
  rmdir,
  unlink,
} from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { fail } from './options.js';

type Settings = {
  target: string;
  directory: boolean;
  mode: string;
  requireExisting: boolean;
  extension: string;
  empty: boolean;
  separator: string;
};

async function inspect(path: string) {
  return lstat(path, { bigint: true }).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== 'ENOENT') throw error;
    return undefined;
  });
}

async function unchanged(path: string, before: BigIntStats | undefined) {
  const after = await inspect(path);
  if (
    before?.dev !== after?.dev ||
    before?.ino !== after?.ino ||
    before?.mtimeNs !== after?.mtimeNs ||
    before?.ctimeNs !== after?.ctimeNs ||
    before?.size !== after?.size
  )
    fail(`destination changed during the job: ${path}`);
}

const partPattern = /^part-[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}\.[\w.-]+$/;

// The staging directory is also an exclusive writer lock. Keep previous versions until
// every sink has committed so another sink's failure can still roll back this one.
export async function stage({
  target,
  directory,
  mode,
  requireExisting,
  extension,
  empty,
  separator,
}: Settings) {
  const parent = dirname(target);
  if (parent === target) fail('choose a destination below the filesystem root');
  if (!requireExisting) await mkdir(parent, { recursive: true });
  const workspace = join(parent, '.' + basename(target) + '.seatunnel-stage');
  await mkdir(workspace, { mode: 0o700 }).catch((error: NodeJS.ErrnoException) => {
    if (error.code === 'EEXIST') fail(`writer already active or recovery required at ${workspace}`);
    throw error;
  });
  const staged = join(workspace, 'data');
  const destination = directory ? join(target, 'part-' + randomUUID() + '.' + extension) : target;

  try {
    const original = await inspect(target);
    if (original && !(directory ? original.isDirectory() : original.isFile()))
      fail(`expected a regular ${directory ? 'directory' : 'file'} at ${target}`);
    if (requireExisting && !original) fail(`destination must exist at ${target}`);
    const previous = directory && original ? await readdir(target, { withFileTypes: true }) : [];
    if (mode === 'ERROR_WHEN_DATA_EXISTS' && (directory ? previous.length : original?.size))
      fail(`data exists at ${target}`);
    if (mode === 'DROP_DATA' && previous.some((entry) => !entry.isFile() || !partPattern.test(entry.name)))
      fail(`DROP_DATA requires a directory containing only generated part files: ${target}`);

    const parts = new Map<string, BigIntStats>();
    if (mode === 'DROP_DATA') {
      for (const entry of previous) {
        const file = join(target, entry.name);
        const info = await inspect(file);
        if (!info?.isFile()) fail(`destination changed during the job: ${file}`);
        parts.set(entry.name, info);
      }
    }

    if (original && !directory) await access(target, constants.W_OK);
    const appending = mode === 'APPEND_DATA' && !directory && !!original?.size;
    if (appending) await copyFile(target, staged);
    const handle = await open(
      staged,
      'a+',
      original && !directory ? Number(original.mode & 0o777n) : 0o666,
    );
    let buffered = '';
    let hasRows = false;
    let closed = false;
    let published: BigIntStats | undefined;
    let publishing = false;
    let madeDirectory = false;
    let rollbackFailed = false;
    const moved: [string, string][] = [];

    async function flush() {
      if (buffered) await handle.writeFile(buffered);
      buffered = '';
    }
    async function finish() {
      if (!closed) {
        await handle.close();
        closed = true;
      }
    }
    async function checkAppend(header: string) {
      if (header) {
        const expected = Buffer.from(header);
        const actual = Buffer.alloc(expected.length);
        await handle.read(actual, 0, actual.length, 0);
        if (!actual.equals(expected)) fail(`header differs from the existing file at ${target}`);
      }
      const tail = Buffer.alloc(Buffer.byteLength(separator));
      const size = (await handle.stat()).size;
      await handle.read(tail, 0, tail.length, Math.max(0, size - tail.length));
      if (size < tail.length || !tail.equals(Buffer.from(separator))) buffered = separator;
    }
    return {
      async writeBytes(bytes: Uint8Array, nonempty: boolean) {
        hasRows ||= nonempty;
        await handle.writeFile(bytes);
      },
      async write(line: string, header: string) {
        if (!hasRows) {
          if (appending) await checkAppend(header);
          else buffered = header;
          hasRows = true;
        }
        buffered += line + separator;
        if (buffered.length >= 65536) await flush();
      },
      async prepare() {
        try {
          await flush();
          if (original && !directory) await handle.chmod(Number(original.mode & 0o777n));
          await handle.sync();
        } finally {
          await finish();
        }
      },
      async commit() {
        await unchanged(target, original);
        if (directory && !original) {
          await mkdir(target);
          madeDirectory = true;
        }
        for (const [name, snapshot] of parts) {
          const before = join(target, name);
          const backup = join(workspace, name);
          await unchanged(before, snapshot);
          await rename(before, backup);
          moved.push([before, backup]);
        }
        if (!hasRows && !empty && (directory || mode !== 'DROP_DATA')) return;
        if (!directory && original) {
          const backup = join(workspace, 'original');
          await link(target, backup);
          await rename(staged, target);
        } else {
          // link() publishes with no-replace semantics if a competing process creates a file.
          await link(staged, destination);
        }
        publishing = true;
        published = await lstat(destination, { bigint: true });
        publishing = false;
      },
      async abort() {
        rollbackFailed = true;
        if (publishing) fail(`inspect the published destination and staged files in ${workspace}`);
        if (published) {
          await unchanged(destination, published);
          if (!directory && original) await rename(join(workspace, 'original'), target);
          else await unlink(destination);
        }
        for (const [before, backup] of moved) await link(backup, before);
        if (madeDirectory) await rmdir(target);
        rollbackFailed = false;
      },
      async close() {
        try {
          await finish();
        } finally {
          if (!rollbackFailed) await rm(workspace, { recursive: true, force: true });
        }
      },
    };
  } catch (error) {
    await rm(workspace, { recursive: true, force: true });
    throw error;
  }
}
