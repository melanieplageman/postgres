/*-------------------------------------------------------------------------
 *
 * freespace.h
 *	  POSTGRES free space map for quickly finding free space in relations
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/freespace.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef FREESPACE_H_
#define FREESPACE_H_

#include "storage/block.h"
#include "storage/buf.h"
#include "storage/relfilelocator.h"
#include "utils/relcache.h"

/* prototypes for public functions in freespace.c */
extern Size GetRecordedFreeSpace(Relation rel, BlockNumber heapBlk);
extern BlockNumber GetPageWithFreeSpace(Relation rel, Size spaceNeeded);
extern BlockNumber FreeSpaceMapRecordAndSearch(Relation rel, BlockNumber oldPage,
											   Size oldSpaceAvail, Size spaceNeeded,
											   Buffer *fsmbuffer);
extern BlockNumber RecordAndGetPageWithFreeSpace(Relation rel,
												 BlockNumber oldPage,
												 Size oldSpaceAvail,
												 Size spaceNeeded);
extern void RecordPageWithFreeSpace(Relation rel, BlockNumber heapBlk,
									Size spaceAvail);
extern bool FreeSpaceMapUpdate(BlockNumber heapBlk, Size spaceAvail, Buffer fsmbuffer);
extern void FreeSpaceMapPin(Relation rel, BlockNumber heapBlk, Buffer *buf);
extern bool FreeSpaceMapPinOk(BlockNumber heapBlk, Buffer buf);
extern void FreeSpaceMapPinExtended(Relation rel, BlockNumber heapBlk,
									Buffer *buf, bool extend);
extern bool FreeSpaceMapUpdateAfterInsert(Buffer buf, BlockNumber heapBlk,
										  Size avail, bool all_frozen);
extern void RecordPageWithFreeSpaceHint(Buffer buf, BlockNumber heapBlk, Size avail);

extern BlockNumber FreeSpaceMapPrepareTruncateRel(Relation rel,
												  BlockNumber nblocks);
extern void FreeSpaceMapVacuum(Relation rel);
extern void FreeSpaceMapVacuumRange(Relation rel, BlockNumber start,
									BlockNumber end);

#endif							/* FREESPACE_H_ */
