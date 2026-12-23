import * as Clock from "effect/Clock";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { Command, Flag, GlobalFlag } from "effect/cli";

import * as BootService from "../cloud/bootService.ts";
import * as DatabaseMaintenance from "../persistence/DatabaseMaintenance.ts";
import { DatabaseArchiveError } from "../persistence/DatabaseArchive.ts";
import { projectLocationFlags, resolveCliAuthConfig } from "./config.ts";
import { lockServerHome } from "./doctor.ts";
import * as CliService from "./service.ts";

const formatBytes = DatabaseMaintenance.formatDatabaseBytes;

export const runArchive = Effect.fn("runArchive")(function* (
  paths: { readonly dbPath: string; readonly serverRuntimeStatePath: string },
  options: {
    readonly olderThanDays: number;
    readonly archivePath: Option.Option<string>;
    readonly apply: boolean;
    readonly vacuum: boolean;
  },
) {
  const maintenance = yield* DatabaseMaintenance.DatabaseMaintenance;
  const archivePath = Option.getOrElse(options.archivePath, () => "");
  if (options.apply && archivePath === "") {
    return yield* new DatabaseArchiveError({
      path: paths.dbPath,
      reason: "--apply needs --archive-path.",
    });
  }
  const run = maintenance.archiveOldThreads(paths.dbPath, {
    olderThanDays: options.olderThanDays,
    archivePath,
    apply: options.apply,
    vacuum: options.vacuum,
    nowMillis: yield* Clock.currentTimeMillis,
  });
  // Dry run takes the same exclusive lock, so the report describes a database nobody can change.
  const service = yield* BootService.BootService;
  const report = yield* service.withStopped(
    lockServerHome(paths).pipe(Effect.andThen(run), Effect.scoped),
  );
  yield* Console.log(
    `Threads finished before ${report.cutoff}: ${report.candidateThreadIds.length} candidates, ${report.selectedThreadIds.length} archivable, ${report.excluded.length} left out.`,
  );
  for (const item of report.excluded) {
    yield* Console.log(`  left out ${item.threadId}: ${item.reason}`);
  }
  for (const { table, rows } of report.tableRows) {
    if (rows > 0) yield* Console.log(`  ${table}: ${rows} rows`);
  }
  if (!report.applied) {
    yield* Console.log(
      options.apply
        ? "\nNothing to archive; nothing changed."
        : "\nDry run: nothing changed. Pass --apply with --archive-path <new file> to archive.",
    );
    return;
  }
  yield* Console.log(
    `\nArchived to ${archivePath}. Database ${formatBytes(report.beforeBytes)} -> ${formatBytes(report.afterBytes)}${options.vacuum ? "" : " (pass --vacuum to return the space to disk)"}.`,
  );
});

export const archiveCommand = Command.make("archive", {
  ...projectLocationFlags,
  olderThanDays: Flag.Int("older-than-days").pipe(
    Flag.withSchema(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
    Flag.withDescription("Archive threads with no active run, last updated more than this many days ago."),
    Flag.withDefault(14),
  ),
  archivePath: Flag.String("archive-path").pipe(
    Flag.withDescription("New SQLite file for the archive. An existing file is never overwritten."),
    Flag.optional,
  ),
  apply: Flag.Boolean("apply").pipe(
    Flag.withDescription("Write the archive and delete the archived threads. Without it, only report."),
    Flag.withDefault(false),
  ),
  vacuum: Flag.Boolean("vacuum").pipe(
    Flag.withDescription("After archiving, VACUUM the database (mmap off) to return space to disk."),
    Flag.withDefault(false),
  ),
}).pipe(
  Command.withDescription(
    "Move finished old threads into a separate SQLite archive. Offline: pauses the background service.",
  ),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const logLevel = yield* GlobalFlag.LogLevel;
      const config = yield* resolveCliAuthConfig(flags, logLevel, {
        prepareDirectories: false,
      });
      yield* runArchive(config, flags).pipe(
        Effect.provide(Layer.merge(DatabaseMaintenance.layer, CliService.layer(config))),
      );
    }),
  ),
);
