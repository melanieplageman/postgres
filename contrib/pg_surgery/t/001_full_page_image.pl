# Copyright (c) 2026, PostgreSQL Global Development Group

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use Test::More;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 1);
$primary->start;
$primary->safe_psql('postgres', q{
	CREATE EXTENSION pg_surgery;
	CREATE EXTENSION pageinspect;
	CREATE TABLE t (i int) WITH (autovacuum_enabled = false);
	INSERT INTO t SELECT generate_series(1, 10000);
	VACUUM t;
});

$primary->backup('base');
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'base', has_streaming => 1);
$standby->start;

# VACUUM extended this table's FSM through its last required leaf page.
my $fsm_leaf = $primary->safe_psql('postgres', q{
	SELECT pg_relation_size('t', 'fsm') / current_setting('block_size')::int - 1
});

for my $fork (qw(main fsm vm))
{
	my $blkno = $fork eq 'fsm' ? $fsm_leaf : 0;
	my $lsn = $primary->safe_psql('postgres',
		"SELECT pg_log_full_page_image('t', '$fork', $blkno)");
	$primary->wait_for_catchup($standby, 'replay', $lsn);
	is($standby->safe_psql('postgres',
		"SELECT lsn FROM page_header(get_raw_page('t', '$fork', $blkno))"),
		$lsn, "replayed full-page image of $fork block $blkno");
}

$standby->stop;
$primary->stop;
done_testing();
