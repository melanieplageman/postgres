
# Copyright (c) 2021-2026, PostgreSQL Global Development Group

# Test replay of FSM leaf updates and verify that an INSERT after truncation
# and promotion does not try to use a removed heap block.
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
wal_consistency_checking = 'heap,heap2'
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
INSERT INTO fsm_test SELECT i, repeat('x', 200) FROM generate_series(1, 2000) i;
VACUUM fsm_test;
});

$node_primary->backup('primary_backup');
my $node_standby = PostgreSQL::Test::Cluster->new('standby');
$node_standby->init_from_backup($node_primary, 'primary_backup',
	has_streaming => 1);
$node_standby->start;

# Uncommitted inserts keep this page from becoming all-visible or needing
# pruning or freezing. VACUUM should log just the changed FSM slot.
$node_primary->safe_psql('postgres', 'CREATE TABLE fsm_only (payload text); CHECKPOINT');
my $writer = $node_primary->background_psql('postgres');
$writer->query_safe('BEGIN');
for my $pass (1 .. 3)
{
	$writer->query_safe(q{INSERT INTO fsm_only VALUES
		(repeat('x', current_setting('block_size')::int / 32))})
	  if $pass < 3;
	my $before = $node_primary->lsn('insert');
	$node_primary->safe_psql('postgres', 'VACUUM fsm_only');
	$node_primary->safe_psql('postgres', 'INSERT INTO flush_barrier VALUES (1)');
	my $after = $node_primary->lsn('flush');
	my $blocks = $node_primary->safe_psql('postgres', qq{
		SELECT block_id, relforknumber, block_fpi_length > 0, block_data_length
		FROM pg_get_wal_block_info('$before', '$after', false)
		WHERE relfilenode = pg_relation_filenode('fsm_only')
			AND record_type = 'PRUNE_VACUUM_SCAN'
	});
	my @expected = ('2|1|t|0', '2|1|f|2', '');
	is($blocks, $expected[$pass - 1], "block references for FSM-only VACUUM pass $pass");
	$node_primary->wait_for_catchup($node_standby);
	my $query = "SELECT pg_freespace('fsm_only', 0)";
	is($node_standby->safe_psql('postgres', $query), $node_primary->safe_psql('postgres', $query),
		"FSM-only VACUUM pass $pass replays the primary's category");
}
$writer->query_safe('COMMIT');
$writer->quit;

# With index cleanup enabled, VACUUM should defer the leaf until the second
# heap pass. With it disabled, VACUUM should log it on the first pass, even
# though the remaining dead items prevent setting the VM.
for my $cleanup (qw(on off))
{
	my $predicate = $cleanup eq 'on' ? 'id % 2 = 1' : 'id % 4 = 0';
	$node_primary->safe_psql('postgres', "DELETE FROM fsm_test WHERE $predicate; CHECKPOINT");
	my $start = $node_primary->lsn('flush');
	$node_primary->safe_psql('postgres', "VACUUM (INDEX_CLEANUP $cleanup) fsm_test");
	# VACUUM need not commit synchronously. Flush its last record before
	# passing the range to pg_walinspect.
	$node_primary->safe_psql('postgres', 'INSERT INTO flush_barrier VALUES (1)');
	my $end = $node_primary->lsn('flush');
	my $record = $cleanup eq 'on' ? 'PRUNE_VACUUM_CLEANUP' : 'PRUNE_VACUUM_SCAN';
	my $has_vm = $cleanup eq 'on' ? 't' : 'f';

	# The first update to the FSM leaf after the checkpoint needs an FPI.
	# Subsequent updates to other slots on that leaf need only a two-byte count.
	is($node_primary->safe_psql('postgres', qq{
		WITH blocks AS (
			SELECT * FROM pg_get_wal_block_info('$start', '$end', false)
			WHERE relfilenode = pg_relation_filenode('fsm_test')
		), leaves AS (
			SELECT * FROM blocks WHERE block_id = 2 AND relforknumber = 1
		)
		SELECT bool_and(record_type = '$record'),
			bool_or(block_fpi_length > 0), bool_or(block_data_length = 2),
			bool_and(EXISTS (SELECT FROM blocks b WHERE b.start_lsn = l.start_lsn
				AND b.block_id = 1 AND b.relforknumber = 2) = '$has_vm'::boolean)
		FROM leaves l
	}), 't|t|t|t', "FSM block images and deltas with index cleanup $cleanup");

	$node_primary->wait_for_catchup($node_standby);
	my $map = q{SELECT blkno, avail FROM pg_freespace('fsm_test') ORDER BY blkno};
	is($node_standby->safe_psql('postgres', $map), $node_primary->safe_psql('postgres', $map),
		"standby FSM matches the primary with index cleanup $cleanup");
}

# Rebuilding the VM without changing heap free space must not log the leaf.
$node_primary->safe_psql('postgres', q{
VACUUM (FREEZE, INDEX_CLEANUP ON) fsm_test;
SELECT pg_truncate_visibility_map('fsm_test');
});
my $start = $node_primary->lsn('flush');
$node_primary->safe_psql('postgres', 'VACUUM fsm_test');
$node_primary->safe_psql('postgres', 'INSERT INTO flush_barrier VALUES (1)');
my $end = $node_primary->lsn('flush');
is($node_primary->safe_psql('postgres', qq{
	SELECT bool_or(relforknumber = 2), bool_or(relforknumber = 1)
	FROM pg_get_wal_block_info('$start', '$end', false)
	WHERE record_type = 'PRUNE_VACUUM_SCAN'
		AND relfilenode = pg_relation_filenode('fsm_test')
}), 't|f', 'setting the VM omits an unchanged FSM leaf');

# Start with block 0 half full and its free space advertised. Each write fits
# a new tuple version on that block and leaves less than 20% free. Only HOT
# should leave the FSM entry alone.
my $blksz = $node_primary->safe_psql('postgres', 'SHOW block_size');
my $payload = 'x' x int($blksz / 3);
my @writes = (
	['INSERT', "INSERT INTO dml_test VALUES (2, '$payload')"],
	['MULTI_INSERT', "COPY dml_test FROM STDIN;\n2\t$payload\n\\.\n"],
	['UPDATE', "UPDATE dml_test SET id = 2, payload = '$payload'"],
	['HOT_UPDATE', "UPDATE dml_test SET payload = '$payload'"],
);
for my $case (@writes)
{
	my ($type, $sql) = @$case;
	$node_primary->safe_psql('postgres', qq{
		CREATE TABLE dml_test (id integer PRIMARY KEY, payload text);
		ALTER TABLE dml_test ALTER COLUMN payload SET STORAGE PLAIN;
		INSERT INTO dml_test VALUES (1, repeat('x', $blksz / 2));
		VACUUM (FREEZE) dml_test;
	});
	my $before = $node_primary->lsn('flush');
	$node_primary->safe_psql('postgres', $sql);
	my $after = $node_primary->lsn('flush');
	my $expected = $type eq 'HOT_UPDATE' ? 'f' : 't';
	is($node_primary->safe_psql('postgres', qq{
		SELECT bool_or(relforknumber = 1)
		FROM pg_get_wal_block_info('$before', '$after', false)
		WHERE split_part(record_type, '+', 1) = '$type'
			AND relfilenode = pg_relation_filenode('dml_test')
	}), $expected, "FSM block reference for $type");
	$node_primary->wait_for_catchup($node_standby);
	my $query = "SELECT pg_freespace('dml_test', 0)";
	is($node_standby->safe_psql('postgres', $query), $node_primary->safe_psql('postgres', $query),
		"FSM category after replaying $type");
	$node_primary->safe_psql('postgres', 'DROP TABLE dml_test');
}

# If the new version goes on another page, the WAL byte count belongs to
# that page, not to the old tuple's block on the same FSM leaf.
$node_primary->safe_psql('postgres', qq{
	CREATE TABLE moved_test (id integer, payload text);
	ALTER TABLE moved_test ALTER COLUMN payload SET STORAGE PLAIN;
	INSERT INTO moved_test VALUES (1, repeat('x', $blksz * 7 / 10)),
		(2, repeat('x', $blksz / 2));
	VACUUM moved_test;
	UPDATE moved_test SET payload = repeat('y', $blksz * 4 / 10) WHERE id = 1;
});
$node_primary->wait_for_catchup($node_standby);
my $moved_map = q{SELECT blkno, avail FROM pg_freespace('moved_test') ORDER BY blkno};
is($node_standby->safe_psql('postgres', $moved_map), $node_primary->safe_psql('postgres', $moved_map),
	'cross-page update replays the destination slot');

# An all-frozen multi-insert advertises space even on a nearly empty page.
$node_primary->safe_psql('postgres', q{
BEGIN;
CREATE TABLE frozen_test (id integer);
COPY frozen_test FROM STDIN (FREEZE);
1
\.
COMMIT;
});
$node_primary->wait_for_catchup($node_standby);
my $space = $node_primary->safe_psql('postgres', "SELECT pg_freespace('frozen_test', 0)");
cmp_ok($space, '>', $blksz / 5, 'COPY FREEZE advertises free space');
is($node_standby->safe_psql('postgres', "SELECT pg_freespace('frozen_test', 0)"),
	$space, 'COPY FREEZE replays the FSM category');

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
