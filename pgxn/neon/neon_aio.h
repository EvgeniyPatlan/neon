/*-------------------------------------------------------------------------
 *
 * neon_aio.h
 *	  Completion of Postgres 18 AIO read handles by smgrs that have no file
 *	  descriptor (the neon pageserver smgr and the WAL-redo in-memory smgr).
 *
 * In v18 every buffered read goes through smgrstartreadv(), which hands the
 * smgr an AIO handle (PgAioHandle) that the smgr must start and that must
 * eventually be completed. md.c does that with pgaio_io_start_readv() on a
 * file descriptor; with io_method=sync the AIO subsystem then performs the
 * pg_preadv() immediately and runs the completion callbacks.
 *
 * Neon's smgrs have no file descriptor: their pages come from the pageserver
 * (or from an in-memory array in the WAL-redo process). They read the pages
 * synchronously into the target buffers with their ordinary readv function
 * first, and then call neon_aio_complete_readv_sync(), which takes the handle
 * through exactly the state transitions of pgaio_io_start_readv() followed
 * by pgaio_io_stage()'s synchronous branch (DEFINED, STAGED, SUBMITTED,
 * COMPLETED_IO, COMPLETED_SHARED and, as the issuing backend, reclaim with
 * the local completion callbacks), except that the pg_preadv() step is
 * replaced by the read that already happened. The completion callbacks see a
 * fully successful read of nblocks * BLCKSZ bytes.
 *
 * The smgr completion callback is md.c's (PGAIO_HCB_MD_READV): the callback
 * table is fixed in core, and md_readv_complete() only converts bytes to
 * blocks and reports errors, which is what is needed here. The buffer
 * manager's callbacks, registered by the caller, then verify the pages and
 * mark the buffers valid.
 *
 * The functions used here (pgaio_io_call_stage, pgaio_io_prepare_submit,
 * pgaio_io_process_completion) are declared in storage/aio_internal.h and are
 * the same ones core's synchronous path uses.
 *
 *-------------------------------------------------------------------------
 */
#ifndef NEON_AIO_H
#define NEON_AIO_H

#if PG_MAJORVERSION_NUM >= 18

#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/aio.h"
#include "storage/aio_internal.h"
#include "storage/smgr.h"

static inline void
neon_aio_complete_readv_sync(PgAioHandle *ioh, SMgrRelation reln,
							 ForkNumber forknum, BlockNumber blocknum,
							 void **buffers, BlockNumber nblocks)
{
	struct iovec *iov;
	int			iovcnt;

	Assert(ioh->state == PGAIO_HS_HANDED_OUT);
	Assert(pgaio_my_backend->handed_out_io == ioh);
	Assert(ioh->op == PGAIO_OP_INVALID);

	/* describe the (already performed) read, like md.c does */
	iovcnt = pgaio_io_get_iovec(ioh, &iov);
	if (nblocks > (BlockNumber) iovcnt)
		elog(ERROR, "read of %u blocks exceeds the AIO iovec limit %d",
			 nblocks, iovcnt);
	for (BlockNumber i = 0; i < nblocks; i++)
	{
		iov[i].iov_base = buffers[i];
		iov[i].iov_len = BLCKSZ;
	}

	/*
	 * The IO is performed by the time anyone could wait for it, so they must
	 * not wait for the IO method (e.g. io_uring) to complete it.
	 */
	pgaio_io_set_flag(ioh, PGAIO_HF_SYNCHRONOUS);
	pgaio_io_set_target_smgr(ioh, reln, forknum, blocknum, nblocks, false);
	pgaio_io_register_callbacks(ioh, PGAIO_HCB_MD_READV, 0);

	/*
	 * pgaio_io_start_readv() + pgaio_io_stage(), synchronous branch. Callers
	 * (smgrstartreadv) already hold interrupts; hold them again, as
	 * pgaio_io_stage() does.
	 */
	HOLD_INTERRUPTS();

	ioh->op_data.read.fd = -1;	/* no file: data is already in the buffers */
	ioh->op_data.read.offset = (uint64) blocknum * BLCKSZ;
	ioh->op_data.read.iov_length = nblocks;
	ioh->op = PGAIO_OP_READV;
	ioh->result = 0;

	pg_write_barrier();
	ioh->state = PGAIO_HS_DEFINED;

	/* allow a new IO to be staged */
	pgaio_my_backend->handed_out_io = NULL;

	pgaio_io_call_stage(ioh);

	pg_write_barrier();
	ioh->state = PGAIO_HS_STAGED;

	pgaio_io_prepare_submit(ioh);	/* -> SUBMITTED */

	/* pgaio_io_perform_synchronously(), without the pg_preadv() */
	START_CRIT_SECTION();
	ioh->result = (int) (nblocks * BLCKSZ);
	pgaio_io_process_completion(ioh, ioh->result);
	END_CRIT_SECTION();

	RESUME_INTERRUPTS();
}

#endif							/* PG_MAJORVERSION_NUM >= 18 */

#endif							/* NEON_AIO_H */
