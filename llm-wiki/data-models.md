# HSYNC Client — Data models & state

The client owns **no wire models**: file/dir/action/tombstone/version/trash types come from
`hsync-common` (SSOT; see its `llm-wiki/data-models.md`) — never redefine them. This page maps the
*client-local* persisted state and how it wraps the common stores.

## Map

| Area | Entry points | Role |
| --- | --- | --- |
| Folder identity | `hsync_client/state/backend.py::resolve_bucket_folder` | `.hsyncfolder` UUIDv4 at the bucket root re-anchors state across rename/move (ADR-0025); per-device `index.db` maps canonical path → UUID |
| Merge base | `hsync_client/state/sync_state.py` (`get_sync_state_store`, `record_base`, `merge_and_record`, `local_version_for_compare`, `upload_version_fields`) | per-path version (`base_hash`, vector-clock lineage, unconfirmed `synced_hash`) over `hsync-common/hsync_common/models/version_store.py::SyncStateStore` (ADR-0022) |
| Tombstones | `hsync_client/state/tombstones.py` (`record_deletion`, `merge_payload`, `destination_mutation_since`) | per-peer deletion markers over `hsync-common/hsync_common/models/tombstone_store.py`, gossiped across mastership changes (ADR-0003) |
| State reset | `hsync_client/state/reset.py::reset_folder_state`, `hsync_client/state/reset.py::resolve_state_db`, `hsync_client/cli/app.py::state_reset` | `hsync state reset`: forget one folder's bases and markers |
| Trash | `hsync_client/sync/trash.py::TrashStore`, `hsync_client/sync/trash.py::delete_local_file`, `hsync_client/sync/trash.py::prune_store` | device-local recoverable deletions (ADR-0056) |
| Runtime config | `hsync_client/config/model.py::HsyncConfig`, `hsync_client/config/model.py::EnvSettings` | merged settings ([cli-config.md](modules/cli-config.md)) |

Versions and tombstones share one SQLite DB per folder under the device dir
(`<device_dir>/syncstate/<uuid>.db`; `HSYNC_STATE_DB` collapses it to one DB). The marker is the only
engine file at the bucket root. Store registries (`_registry`) are keyed by folder UUID, so tests that switch
`LOCAL_BUCKET` stay isolated; writes are RLock-guarded because the transfer pool records bases in parallel,
and persistence is one flush per sync.

## Invariants & gotchas

- **No wall-clock trust for direction.** The causal matrix (`resolve_three_way`) picks direction/conflict;
  `corrected_mtime` (`hsync_client/state/sync_state.py::_corrected_mtime_of`, ADR-0023) only breaks ties.
- **A recorded edit is not a common ancestor until the peer holds it.** `note_local_edit` advances
  `base_hash` before the upload, so comparing against it would read a failed upload as "local unchanged" and
  overwrite the edit. `local_version_and_base` returns the last confirmed hash instead, unless the remote
  clock covers the edit; `record_base`/`merge_and_record`/`confirm_local_edit` confirm it. Use
  `get_synced_hash` for what the peer holds (delta upload base, symlink replacement, metadata pushes) and
  `get_base_hash` for the recorded version.
- **Only a positive `409` confirms** (`hsync_client/transfer/upload.py::_handle_upload_conflict_response`):
  "already present", or a named `conflicted_copy`. Any other `409` keeps the edit for the next cycle.
- **A version minted for a path is seeded from its deletion marker**
  (`hsync_client/state/sync_state.py::_mint_clock`): a re-created path keeps the marker but loses its stored
  version; minting from an empty clock made the new file a causal ancestor of the marker and peers deleted it.
  The p2p master clears its own marker only after the broadcast resolved the version.
- **Delete-vs-recreate is causal**: a marker whose clock *dominates* the local clock proves the local copy is
  a stale ancestor; a concurrent local edit is an intentional re-creation and is kept.
- **A marker is minted by every path that removes a name** (delete incl. files under a deleted dir, move out,
  file rename, every file vacated by a directory rename —
  `hsync_client/sync/file_event_handler.py::BaseFileEventHandler._mark_dir_rename_vacated`); directories
  themselves carry none. The clock starts from the stored version (or this node's first tick) and is ticked
  once, so a peer that downloaded the advertised version gets a dominating marker and removes the old path.
- **Pre-commit re-validation of transfers**: the watcher mints markers immediately, so a download/delta commit
  snapshots the destination and re-checks `destination_mutation_since` right before `os.replace`
  (`hsync_client/transfer/download.py::_prepare_download_target`,
  `hsync_client/transfer/download.py::_stream_download_body`,
  `hsync_client/p2p/delta.py::handle_delta_apply`). A path deleted/renamed/recreated meanwhile is never
  resurrected or clobbered; a marker present and unchanged at snapshot does not block.
- **A directory name carries no marker**: protection comes from the event contract — `modified` never
  materialises a directory, and a materialising event inside an in-flight recursive delete is dropped
  (`hsync-common/hsync_common/deletions.py::begin_tree_delete`, transient, never persisted).
- **State reset can never delete a file**: with no merge base the cycle mints no tombstone and
  `delete_remote` needs a dominating clock. Cost: full rescan; earlier deletions may be undone. It holds the
  folder's `InstanceLock` (refuses while a sync runs), never creates a marker/index row/empty DB, shares
  `canonical_path`/`state_index_db` with the engine, and deletes rows in one transaction
  (`StateDb.reset_folder`). `ResetReport` field names are the desktop's contract
  (`hsync-common/hsync_common/protocol/cli_report.py::ResetReport`).
- **Trash never opens the state DB** (listing/restoring works during a sync; the DB keeps one writer). A
  restore is a plain file write; the engine's delete-vs-recreate rule makes it propagate again. One entry per
  deletion; restore takes the newest. Policy values (`TREE_TRASH_MAX_FILES`, sweep interval, unrecoverable
  verdicts) and the sweep rule (`hsync-common/hsync_common/models/trash.py::plan_trash_sweep`) live in
  hsync-common (`trash-contract` fixture, asserted by Android); `tests/test_trash_contract.py` pins the client.
  `hsync_client/sync/trash.py::delete_local_file` is the single removal path (cycle, `event_dispatch`, p2p
  master); `store_for_folder` refuses a root inside the synced folder.
- **Windows keys**: local state keys are separator/normalization independent
  (`hsync-common/hsync_common/models/_util.py::_strip_prefix_components`).

## Cross-repo contracts

- `hsync-common`: `File`, `Dir`, `SyncAction`, `TombstoneEntry`/`TombstoneStore`, `TrashEntry`, version
  types and `resolve_three_way` (`hsync-common/hsync_common/models/`); JSON record envelope and metadata
  restore (`hsync-common/hsync_common/fs.py::read_json_record`,
  `hsync-common/hsync_common/fs.py::apply_recorded_metadata`).
- `hsync-desktop` parses `hsync trash list --json` and `state reset --json`
  (`hsync-desktop/hsync_desktop/engine/cli.py::reset_sync_state`); both are front-end contracts.
- `file_status` events carry a required `synced_at` from
  `hsync_client/state/sync_state.py::synced_at_for_relpath` (the merge base's own `ts`; `0` = never agreed;
  ADR-0060) — front-ends date rows with it, not their own clock.

## See also

[architecture.md](architecture.md) · [decisions.md](decisions.md) · [modules/sync-core.md](modules/sync-core.md) ·
`../docs/configuration.md`
