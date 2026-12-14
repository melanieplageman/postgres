
# Copyright (c) 2021-2026, PostgreSQL Global Development Group

# Test FSM-driven INSERT just after truncation clears FSM slots indicating
# free space in removed blocks.
# The FSM mustn't return a page that doesn't exist (anymore).
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node_primary = PostgreSQL::Test::Cluster->new('primary');
$node_primary->init(allows_streaming => 1);

$node_primary->append_conf(
	'postgresql.conf', qq{
wal_log_hints = on
max_prepared_transactions = 5
autovacuum = off
wal_consistency_checking = 'heap2'
});

# Create a primary node and its standby, initializing both with some data
# at the same time.
$node_primary->start;
$node_primary->safe_psql('postgres', q{
CREATE EXTENSION pg_freespacemap;
CREATE EXTENSION pg_visibility;
CREATE EXTENSION pg_walinspect;
CREATE TABLE flush_barrier (id integer);
CREATE TABLE fsm_test (id integer PRIMARY KEY, payload text);
INSERT INTO fsm_test SELECT i, repeat('x', 200)
	FROM generate_series(1, 2000) i;
VACUUM fsm_test;
});

$node_primary->backup('primary_backup');
my $node_standby = PostgreSQL::Test::Cluster->new('standby');
$node_standby->init_from_backup($node_primary, 'primary_backup',
	has_streaming => 1);
$node_standby->start;

# An uncommitted insert leaves VACUUM with only an FSM hint to update.
$node_primary->safe_psql('postgres',
	'CREATE TABLE fsm_only (i int)');
my $writer = $node_primary->background_psql('postgres');
$writer->query_safe('BEGIN; INSERT INTO fsm_only VALUES (1)');
my $query = "SELECT pg_freespace('fsm_only', 0)";
my $old_space = $node_primary->safe_psql('postgres', $query);
my $before = $node_primary->lsn('insert');
$node_primary->safe_psql('postgres', 'VACUUM fsm_only');
# VACUUM may return before its last WAL record is flushed. Commit a
# write so the flush LSN includes all the records we inspect.
$node_primary->safe_psql('postgres',
	'INSERT INTO flush_barrier VALUES (1)');
my $after = $node_primary->lsn('flush');
is($node_primary->safe_psql('postgres', qq{
	SELECT count(*)
	FROM pg_get_wal_block_info('$before', '$after', false)
	WHERE relfilenode = pg_relation_filenode('fsm_only')
		AND record_type = 'PRUNE_VACUUM_SCAN'
}), '0', 'an FSM hint alone does not emit a prune record');
cmp_ok($node_primary->safe_psql('postgres', $query), '>', $old_space,
	'VACUUM still refreshes the free-space estimate');
$writer->query_safe('COMMIT');
$writer->quit;

# With index cleanup enabled, VACUUM should defer the leaf until the
# second heap pass. With it disabled, VACUUM should log it on the first
# pass, even though the remaining dead items prevent setting the VM.
# Delete a different third of the rows each time, leaving the rest live.
for my $cleanup (qw(on off))
{
	my $remainder = $cleanup eq 'on' ? 0 : 1;
	$node_primary->safe_psql('postgres',
		"DELETE FROM fsm_test WHERE id % 3 = $remainder");
	my $start = $node_primary->lsn('flush');
	$node_primary->safe_psql('postgres',
		"VACUUM (INDEX_CLEANUP $cleanup) fsm_test");
	$node_primary->safe_psql('postgres',
		'INSERT INTO flush_barrier VALUES (1)');
	my $end = $node_primary->lsn('flush');
	my $record =
	  $cleanup eq 'on' ? 'PRUNE_VACUUM_CLEANUP' : 'PRUNE_VACUUM_SCAN';
	my $forks = $cleanup eq 'on' ? '{0,2,1}' : '{0,1}';

	# Each leaf belongs to a prune record with the heap and, if set, VM.
	is($node_primary->safe_psql('postgres', qq{
		SELECT DISTINCT record_type,
			array_agg(relforknumber ORDER BY block_id)
		FROM pg_get_wal_block_info('$start', '$end', false)
		WHERE relfilenode = pg_relation_filenode('fsm_test')
		GROUP BY start_lsn, record_type
		HAVING bool_or(block_id = 2 AND relforknumber = 1)
	}), "$record|$forks",
		"prune record forks with index cleanup $cleanup");

	# Check that replay restores the recorded free-space estimates
	$node_primary->wait_for_catchup($node_standby);
	my $map = q{
		SELECT blkno, avail FROM pg_freespace('fsm_test') ORDER BY blkno
	};
	is($node_standby->safe_psql('postgres', $map),
		$node_primary->safe_psql('postgres', $map),
		"standby FSM matches the primary with index cleanup $cleanup");
}

# Rebuilding the VM without changing heap free space must not log the
# leaf.
$node_primary->safe_psql('postgres', q{
VACUUM (FREEZE, INDEX_CLEANUP ON) fsm_test;
SELECT pg_truncate_visibility_map('fsm_test');
});
my $start = $node_primary->lsn('flush');
$node_primary->safe_psql('postgres', 'VACUUM fsm_test');
$node_primary->safe_psql('postgres',
	'INSERT INTO flush_barrier VALUES (1)');
my $end = $node_primary->lsn('flush');
is($node_primary->safe_psql('postgres', qq{
	SELECT bool_or(relforknumber = 2), bool_or(relforknumber = 1)
	FROM pg_get_wal_block_info('$start', '$end', false)
	WHERE record_type = 'PRUNE_VACUUM_SCAN'
		AND relfilenode = pg_relation_filenode('fsm_test')
}), 't|f', 'setting the VM omits an unchanged FSM leaf');

# Two heap pages share an FSM leaf. Pruning a HOT chain on the first
# page sets the VM and acquires the leaf for a hint update. The same
# index scan can include the retained leaf when it prunes the next page.
my $blksz = $node_primary->safe_psql('postgres', 'SHOW block_size');
$node_primary->safe_psql('postgres', qq{
	CREATE TABLE pin_test (id int PRIMARY KEY, pad text);
	ALTER TABLE pin_test ALTER COLUMN pad SET STORAGE PLAIN;
	INSERT INTO pin_test SELECT i, repeat('x', $blksz * 35 / 100)
		FROM generate_series(0, 3) i;
	VACUUM (FREEZE) pin_test;
	UPDATE pin_test
	SET pad = repeat('y', pg_freespace('pin_test', 0)::int
		- $blksz / 16)
	WHERE id % 2 = 0;
});
my $first_slot = "SELECT pg_freespace('pin_test', 0)";
my $before_scan = $node_primary->safe_psql('postgres', $first_slot);
$start = $node_primary->lsn('insert');
$node_primary->safe_psql('postgres', q{
	SET enable_seqscan = off;
	SET enable_indexonlyscan = off;
	SELECT length(pad) FROM pin_test ORDER BY id;
	INSERT INTO flush_barrier VALUES (1);
});
$end = $node_primary->lsn('flush');
is($node_primary->safe_psql('postgres', qq{
	SELECT max(relblocknumber) FILTER (WHERE relforknumber = 0),
		bool_or(relforknumber = 2), bool_or(relforknumber = 1)
	FROM pg_get_wal_block_info('$start', '$end', false)
	WHERE record_type = 'PRUNE_ON_ACCESS'
		AND relfilenode = pg_relation_filenode('pin_test')
	GROUP BY start_lsn ORDER BY start_lsn
}), "0|t|f\n1|t|t",
	'on-access prune logs only an already-pinned leaf');
cmp_ok($node_primary->safe_psql('postgres', $first_slot), '>',
	$before_scan, 'pin miss refreshes the hint');
$node_primary->wait_for_catchup($node_standby);
is($node_standby->safe_psql('postgres', $first_slot),
	$node_primary->safe_psql('postgres', $first_slot),
	'redo refreshes the hint for the unregistered leaf');

# Exercise FSM-driven insertion after truncation and promotion.

$node_primary->psql(
	'postgres', qq{
create table testtab (a int, b char(100));
insert into testtab select generate_series(1,1000), 'foo';
insert into testtab select generate_series(1,1000), 'foo';
delete from testtab where ctid > '(8,0)';
});

# Take a lock on the table to prevent following vacuum from truncating it
$node_primary->psql(
	'postgres', qq{
begin;
lock table testtab in row share mode;
prepare transaction 'p1';
});

# Vacuum, update FSM without truncation
$node_primary->psql('postgres', 'vacuum verbose testtab');

# Force a checkpoint
$node_primary->psql('postgres', 'checkpoint');

# Now do some more insert/deletes, another vacuum to ensure full-page writes
# are done
$node_primary->psql(
	'postgres', qq{
insert into testtab select generate_series(1,1000), 'foo';
delete from testtab where ctid > '(8,0)';
vacuum verbose testtab;
});

# Ensure all buffers are now clean on the standby
$node_standby->psql('postgres', 'checkpoint');

# Release the lock, vacuum again which should lead to truncation
$node_primary->psql(
	'postgres', qq{
rollback prepared 'p1';
vacuum verbose testtab;
});

$node_primary->psql('postgres', 'checkpoint');
my $until_lsn =
  $node_primary->safe_psql('postgres', "SELECT pg_current_wal_lsn();");

# Wait long enough for standby to receive and apply all WAL
my $caughtup_query =
  "SELECT '$until_lsn'::pg_lsn <= pg_last_wal_replay_lsn()";
$node_standby->poll_query_until('postgres', $caughtup_query)
  or die "Timed out while waiting for standby to catch up";

# Promote the standby
$node_standby->promote;
$node_standby->psql('postgres', 'checkpoint');

# Restart to discard in-memory copy of FSM
$node_standby->restart;

# Insert should work on standby
is( $node_standby->psql(
		'postgres',
		qq{insert into testtab select generate_series(1,1000), 'foo';}),
	0,
	'INSERT succeeds with truncated relation FSM');

done_testing();
