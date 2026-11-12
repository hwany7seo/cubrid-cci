/*
 * Copyright (c) 2016 CUBRID Corporation.
 *
 * Redistribution and use in source and binary forms, with or without modification,
 * are permitted provided that the following conditions are met:
 *
 * - Redistributions of source code must retain the above copyright notice,
 *   this list of conditions and the following disclaimer.
 *
 * - Redistributions in binary form must reproduce the above copyright notice,
 *   this list of conditions and the following disclaimer in the documentation
 *   and/or other materials provided with the distribution.
 *
 * - Neither the name of the <ORGANIZATION> nor the names of its contributors
 *   may be used to endorse or promote products derived from this software without
 *   specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
 * IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
 * INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF
 * LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE
 * OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED
 * OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 */

/*
 * holdable_close_test.c - holdable cursor deferred(batched) close test for CCI.
 *
 *   The same scenarios as the JDBC driver's test/HoldableCloseTest.java.
 *
 *   A PROTOCOL_V13 or later broker closes several cursors in one CAS_FC_CURSOR_CLOSE, so
 *   cci_close_query_result () on a holdable connection only marks the req handle and the driver sends the
 *   pending closes together when DEFERRED_CURSOR_CLOSE_MAX (5) of them are pending. A pending close is
 *   dropped without sending when its handle is executed again, moved to its next result or closed.
 *
 *   Verification reads the broker SQL log (SQL_LOG=ON): fn_cursor_close writes
 *   "cursor_close srv_h_id N" for each cursor it closes. The test puts boundaries in the log with marker
 *   queries (SELECT 'HCT:<token>:<label>' FROM db_root) on the same connection and checks the
 *   cursor_close lines between two markers. Marker handles are closed with cci_close_req_handle () only,
 *   which never defers a cursor close.
 *
 *   usage: holdable_close_test <url> [user] [password] [iterations] [verbose]
 *     url        e.g. cci:CUBRID:localhost:33000:demodb:::  (a shard broker port for the shard run)
 *     iterations point-select iterations (default 2000)
 *     env HOLDABLE_BROKER_LOG_DIR : broker SQL log dir (default $CUBRID/log/broker/sql_log).
 *                                   If it is not available, the log checks are skipped.
 *     env HOLDABLE_SHARD_ID       : shard broker only. the shard that holds the test table (default 0)
 *
 *   shard broker (cci_is_shard ()): every statement gets a "/ *+ shard_id(N) * /" hint. Between transactions
 *   the proxy may hand the connection to another CAS, so the scenarios 1~9 run while a big holdable result
 *   ("pin") is open: the proxy keeps a context with a holdable result on its CAS, which puts every request
 *   of those scenarios in one CAS SQL log. Scenarios 10~12 run without the pin and check the proxy paths.
 *
 *   scenarios
 *     1  holdable point-select: re-executing the same handle supersedes the pending close (cursor_close 0)
 *     2  non-holdable point-select: baseline (cursor_close 0)
 *     3  holdable cursor survives commit: commit sends no cursor_close
 *     5  handle id reuse: cci_close_req_handle drops the pending close, the reused id returns full rows
 *     7  deferred batch timeline: closes 1~4 send nothing, the 5th sends 5 ids in one request
 *     9  multi-result + cci_next_result: a batch flush never closes the live next result
 *    10  (shard) closes of results from every shard, the connection moving between CASes: batches are
 *        answered by the proxy, every query returns the right row
 *    11  (shard) a batch mixing ids of another shard's statements reaches the CAS of a live big result:
 *        the proxy skips the foreign ids and the live result still returns every row
 *    12  (shard) a batch with only foreign ids while a big result is live: the proxy answers it
 *        without the CAS (old proxy: assert), the live result still returns every row
 *    13  (shard) a big holdable result read in part, cci_close_query_result () + cci_close_req_handle (): the
 *        CAS lets the connection go, so queries on the other shards work afterwards
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <dirent.h>
#include <unistd.h>

#include "cas_cci.h"

#define TABLE           "holdable_close_test"
#define ROWS            200
#define BATCH_MAX       5	/* must be DEFERRED_CURSOR_CLOSE_MAX of the driver */
#define POINT_SQL       "SELECT id, val FROM " TABLE " WHERE id = ?"
#define SCAN_SQL        "SELECT id, val FROM " TABLE
#define CC_TEXT         "cursor_close srv_h_id "
#define MAX_PATH_LEN    1024
#define MAX_SQL_LEN     512
/* a result bigger than a shard CAS fetch buffer (512KB): the CAS keeps it open after the execute */
#define BIG_SQL         "SELECT a.class_name, b.class_name FROM db_class a, db_class b, db_class c"

static int n_pass = 0;
static int n_fail = 0;
static int n_skip = 0;
static int verbose = 0;
static int con = -1;

static char log_dir[MAX_PATH_LEN];
static char log_file[MAX_PATH_LEN * 2];
static char token[32];
static char *log_buf = NULL;	/* whole broker SQL log (.bak + current) */

static int is_shard = 0;
static int num_shards = 0;
static int table_shard = 0;	/* shard that holds the test table */

/* ------------------------------------------------------------------ */
/* sql text                                                            */
/* ------------------------------------------------------------------ */

/* sql with the shard hint of the given shard (shard broker only); returns one of a few rotating buffers */
static const char *
sql_on (int shard_id, const char *sql)
{
  static char bufs[8][MAX_SQL_LEN];
  static int next = 0;
  char *buf = bufs[next];

  next = (next + 1) % 8;
  if (is_shard)
    {
      snprintf (buf, MAX_SQL_LEN, "%s /*+ shard_id(%d) */", sql, shard_id);
    }
  else
    {
      snprintf (buf, MAX_SQL_LEN, "%s", sql);
    }
  return buf;
}

/* sql on the shard of the test table */
static const char *
Q (const char *sql)
{
  return sql_on (table_shard, sql);
}

/* ------------------------------------------------------------------ */
/* result reporting                                                    */
/* ------------------------------------------------------------------ */

static void
check (const char *name, int ok, const char *detail)
{
  if (ok)
    {
      n_pass++;
      printf ("  [PASS] %s\n", name);
    }
  else
    {
      n_fail++;
      printf ("  [FAIL] %s -- %s\n", name, detail != NULL ? detail : "");
    }
}

static void
skip_check (const char *name)
{
  n_skip++;
  printf ("  [SKIP] %s (broker log not available)\n", name);
}

static void
print_err (const char *what, int res, T_CCI_ERROR * err)
{
  printf ("  error: %s failed (%d, %d: %s)\n", what, res, err->err_code, err->err_msg);
}

/* ------------------------------------------------------------------ */
/* broker SQL log                                                      */
/* ------------------------------------------------------------------ */

static char *
read_file_append (const char *path, char *buf)
{
  FILE *fp;
  long size;
  size_t old_len = (buf != NULL) ? strlen (buf) : 0;
  char *new_buf;

  fp = fopen (path, "rb");
  if (fp == NULL)
    {
      return buf;
    }
  fseek (fp, 0, SEEK_END);
  size = ftell (fp);
  fseek (fp, 0, SEEK_SET);
  if (size <= 0)
    {
      fclose (fp);
      return buf;
    }

  new_buf = (char *) realloc (buf, old_len + size + 1);
  if (new_buf == NULL)
    {
      fclose (fp);
      return buf;
    }
  size = (long) fread (new_buf + old_len, 1, size, fp);
  new_buf[old_len + size] = '\0';
  fclose (fp);
  return new_buf;
}

static char *
read_log (const char *path)
{
  char bak[MAX_PATH_LEN * 2 + 8];
  char *buf = NULL;

  snprintf (bak, sizeof (bak), "%s.bak", path);
  buf = read_file_append (bak, buf);
  buf = read_file_append (path, buf);
  return buf;
}

static void
marker_text (const char *label, char *out, size_t out_size)
{
  snprintf (out, out_size, "HCT:%s:%s'", token, label);
}

/* execute a marker query on the connection: it leaves a boundary in the broker SQL log */
static void
mark (const char *label)
{
  char sql[256];
  int req, res;
  T_CCI_ERROR err;

  snprintf (sql, sizeof (sql), "SELECT 'HCT:%s:%s' FROM db_root", token, label);
  req = cci_prepare (con, (char *) Q (sql), 0, &err);
  if (req < 0)
    {
      print_err ("marker prepare", req, &err);
      return;
    }
  res = cci_execute (req, 0, 0, &err);
  if (res < 0)
    {
      print_err ("marker execute", res, &err);
    }
  /* no cci_close_query_result (): it would defer a cursor close and disturb the counts */
  cci_close_req_handle (req);
}

static int
locate_log (void)
{
  char needle[128];
  int attempt;

  if (log_dir[0] == '\0')
    {
      return 0;
    }

  marker_text ("begin", needle, sizeof (needle));
  for (attempt = 0; attempt < 10; attempt++)
    {
      DIR *dp = opendir (log_dir);
      struct dirent *de;

      if (dp == NULL)
	{
	  return 0;
	}
      while ((de = readdir (dp)) != NULL)
	{
	  size_t len = strlen (de->d_name);
	  char path[MAX_PATH_LEN * 2];
	  char *buf;

	  if (len < 8 || strcmp (de->d_name + len - 8, ".sql.log") != 0)
	    {
	      continue;
	    }
	  snprintf (path, sizeof (path), "%s/%s", log_dir, de->d_name);
	  buf = read_log (path);
	  if (buf != NULL && strstr (buf, needle) != NULL)
	    {
	      snprintf (log_file, sizeof (log_file), "%s", path);
	      free (buf);
	      closedir (dp);
	      return 1;
	    }
	  free (buf);
	}
      closedir (dp);
      usleep (300 * 1000);
    }
  return 0;
}

/* re-read the log until the label marker shows up (up to ~3 seconds) */
static int
refresh_log (const char *label)
{
  char needle[128];
  int attempt;

  if (log_file[0] == '\0')
    {
      return 0;
    }

  marker_text (label, needle, sizeof (needle));
  for (attempt = 0; attempt < 10; attempt++)
    {
      free (log_buf);
      log_buf = read_log (log_file);
      if (log_buf != NULL && strstr (log_buf, needle) != NULL)
	{
	  return 1;
	}
      usleep (300 * 1000);
    }
  printf ("  warn: marker '%s' not found in %s\n", label, log_file);
  return 0;
}

typedef struct
{
  int count;			/* cursor_close lines */
  int distinct;			/* distinct srv_h_id */
  int groups;			/* runs of consecutive cursor_close lines (= requests) */
  int ids[64];
} CC_STAT;

/* cursor_close lines between the lines of two markers (exclusive) */
static int
segment_stat (const char *from_label, const char *to_label, CC_STAT * st)
{
  char from[128], to[128];
  char *a, *b, *line, *eol;
  int in_group = 0;
  int i;

  memset (st, 0, sizeof (CC_STAT));
  if (log_buf == NULL)
    {
      return 0;
    }

  marker_text (from_label, from, sizeof (from));
  marker_text (to_label, to, sizeof (to));
  a = strstr (log_buf, from);
  b = strstr (log_buf, to);
  if (a == NULL || b == NULL || b <= a)
    {
      return 0;
    }

  /* the line after the "from" marker line ... the start of the "to" marker line */
  line = strchr (a, '\n');
  while (b > log_buf && b[-1] != '\n')
    {
      b--;
    }

  while (line != NULL && line < b)
    {
      char *cc;

      line++;
      if (line >= b)
	{
	  break;
	}
      eol = strchr (line, '\n');
      if (eol == NULL || eol > b)
	{
	  eol = b;
	}

      cc = strstr (line, CC_TEXT);
      if (cc != NULL && cc < eol)
	{
	  int id = atoi (cc + strlen (CC_TEXT));
	  int dup = 0;

	  if (!in_group)
	    {
	      st->groups++;
	      in_group = 1;
	    }
	  for (i = 0; i < st->count && i < 64; i++)
	    {
	      if (st->ids[i] == id)
		{
		  dup = 1;
		}
	    }
	  if (!dup)
	    {
	      st->distinct++;
	    }
	  if (st->count < 64)
	    {
	      st->ids[st->count] = id;
	    }
	  st->count++;
	}
      else if (eol > line)
	{
	  in_group = 0;
	}
      line = (eol < b) ? eol : NULL;
    }
  return 1;
}

static int
count_in_segment (const char *from_label, const char *to_label, const char *a, const char *b)
{
  char from[128], to[128];
  char *s, *e, *p;
  int n = 0;

  if (log_buf == NULL)
    {
      return -1;
    }
  marker_text (from_label, from, sizeof (from));
  marker_text (to_label, to, sizeof (to));
  s = strstr (log_buf, from);
  e = strstr (log_buf, to);
  if (s == NULL || e == NULL || e <= s)
    {
      return -1;
    }
  for (p = strstr (s, a); p != NULL && p < e; p = strstr (p + 1, a))
    {
      char *eol = strchr (p, '\n');
      char *q = strstr (p, b);

      if (q != NULL && (eol == NULL || q < eol))
	{
	  n++;
	}
    }
  return n;
}

static void
expect_no_cursor_close (const char *scn, const char *what)
{
  char begin[64], end[64];
  CC_STAT st;
  char detail[64];

  snprintf (begin, sizeof (begin), "%s:begin", scn);
  snprintf (end, sizeof (end), "%s:end", scn);
  mark (end);
  if (!refresh_log (end) || !segment_stat (begin, end, &st))
    {
      skip_check (what);
      return;
    }
  printf ("  broker: cursor_close=%d\n", st.count);
  snprintf (detail, sizeof (detail), "cursor_close=%d", st.count);
  check (what, st.count == 0, detail);
}

/* ------------------------------------------------------------------ */
/* helpers                                                             */
/* ------------------------------------------------------------------ */

/* DDL; a unique comment keeps the shard proxy from reusing a statement prepared by an earlier run
 * (a pooled "DROP TABLE IF EXISTS" prepared while the table did not exist never drops it) */
static int
exec_sql (const char *sql)
{
  static int seq = 0;
  char text[MAX_SQL_LEN];
  T_CCI_ERROR err;
  int req, res;

  snprintf (text, sizeof (text), "%s /* HCT:%s:%d */", sql, token, ++seq);
  req = cci_prepare (con, (char *) Q (text), 0, &err);
  if (req < 0)
    {
      print_err ("prepare", req, &err);
      return req;
    }
  res = cci_execute (req, 0, 0, &err);
  if (res < 0)
    {
      print_err ("execute", res, &err);
    }
  cci_close_req_handle (req);
  return res;
}

/* move to the next row and read it; 1: row, 0: end, <0: error */
static int
next_row (int req, T_CCI_ERROR * err)
{
  int res, ind;
  char *val;

  res = cci_cursor (req, 1, CCI_CURSOR_CURRENT, err);
  if (res == CCI_ER_NO_MORE_DATA)
    {
      return 0;
    }
  if (res < 0)
    {
      return res;
    }
  res = cci_fetch (req, err);
  if (res < 0)
    {
      return res;
    }
  res = cci_get_data (req, 1, CCI_A_TYPE_STR, &val, &ind);
  if (res < 0)
    {
      return res;
    }
  return 1;
}

static int
drain_all (int req, int already, T_CCI_ERROR * err)
{
  int n = already, res;

  while ((res = next_row (req, err)) > 0)
    {
      n++;
    }
  return (res < 0) ? res : n;
}

/* prepare + bind id + execute; returns req handle (<0: error) */
static int
open_point (int id, T_CCI_ERROR * err)
{
  int req, res;

  req = cci_prepare (con, (char *) Q (POINT_SQL), 0, err);
  if (req < 0)
    {
      return req;
    }
  cci_bind_param (req, 1, CCI_A_TYPE_INT, &id, CCI_U_TYPE_INT, 0);
  res = cci_execute (req, 0, 0, err);
  if (res < 0)
    {
      cci_close_req_handle (req);
      return res;
    }
  return req;
}

static long
elapsed_ms (struct timespec *t0)
{
  struct timespec t1;

  clock_gettime (CLOCK_MONOTONIC, &t1);
  return (t1.tv_sec - t0->tv_sec) * 1000L + (t1.tv_nsec - t0->tv_nsec) / 1000000L;
}

static int
setup (void)
{
  char sql[256];
  int i, req, res;
  T_CCI_ERROR err;

  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
  exec_sql ("DROP TABLE IF EXISTS " TABLE);
  res = exec_sql ("CREATE TABLE " TABLE " (id INT PRIMARY KEY, val VARCHAR(64))");
  if (res < 0)
    {
      printf ("  setup: create table failed (%d)\n", res);
      check ("setup: create the test table", 0, "create table failed");
      return res;
    }

  req = cci_prepare (con, (char *) Q ("INSERT INTO " TABLE " (id, val) VALUES (?, ?)"), 0, &err);
  if (req < 0)
    {
      print_err ("setup prepare", req, &err);
      return req;
    }
  for (i = 1; i <= ROWS; i++)
    {
      snprintf (sql, sizeof (sql), "row-%d", i);
      cci_bind_param (req, 1, CCI_A_TYPE_INT, &i, CCI_U_TYPE_INT, 0);
      cci_bind_param (req, 2, CCI_A_TYPE_STR, sql, CCI_U_TYPE_STRING, 0);
      res = cci_execute (req, 0, 0, &err);
      if (res < 0)
	{
	  print_err ("setup insert", res, &err);
	  cci_close_req_handle (req);
	  return res;
	}
    }
  cci_close_req_handle (req);
  printf ("  setup: %s created, %d rows inserted\n", TABLE, ROWS);
  return 0;
}

/* ------------------------------------------------------------------ */
/* scenarios                                                           */
/* ------------------------------------------------------------------ */

/* 1, 2: prepare once, execute + read 1 row + cci_close_query_result () repeatedly */
static long
point_select_throughput (int holdable, int iters)
{
  const char *tag = holdable ? "holdable" : "non-holdable";
  const char *scn = holdable ? "s1" : "s2";
  char begin[16], end[16], name[128], detail[128];
  struct timespec t0;
  T_CCI_ERROR err;
  int i, req, res, id;
  long ms;
  int errors = 0;
  CC_STAT st;

  printf ("\n[SCENARIO:%d %s-autocommit point-select N=%d]  (expect: execute %d, cursor_close 0)\n",
	  holdable ? 1 : 2, tag, iters, iters);

  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
  cci_set_holdability (con, holdable);
  snprintf (begin, sizeof (begin), "%s:begin", scn);
  snprintf (end, sizeof (end), "%s:end", scn);
  mark (begin);

  clock_gettime (CLOCK_MONOTONIC, &t0);
  req = cci_prepare (con, (char *) Q (POINT_SQL), 0, &err);
  if (req < 0)
    {
      print_err ("prepare", req, &err);
      cci_set_holdability (con, 1);
      return 0;
    }
  for (i = 0; i < iters; i++)
    {
      id = (i % ROWS) + 1;
      cci_bind_param (req, 1, CCI_A_TYPE_INT, &id, CCI_U_TYPE_INT, 0);
      res = cci_execute (req, 0, 0, &err);
      if (res < 0)
	{
	  errors++;
	  continue;
	}
      next_row (req, &err);
      if (verbose)
	{
	  printf ("  [OP close id=%d (%s)]\n", id, tag);
	}
      /* holdable: deferred (pending) -> the next execute supersedes it */
      cci_close_query_result (req, &err);
    }
  cci_close_req_handle (req);
  ms = elapsed_ms (&t0);
  cci_set_holdability (con, 1);
  mark (end);
  printf ("  -> %s elapsed %ld ms (%.1f us/op)\n", tag, ms, iters > 0 ? (ms * 1000.0) / iters : 0.0);

  snprintf (name, sizeof (name), "%s: no execute error", tag);
  snprintf (detail, sizeof (detail), "errors=%d", errors);
  check (name, errors == 0, detail);

  if (refresh_log (end) && segment_stat (begin, end, &st))
    {
      /* a failed execute is retried by the driver/proxy (e.g. the shard proxy re-prepares a pooled
       * statement whose table was re-created): count the successful ones */
      int execs = count_in_segment (begin, end, "execute srv_h_id", "FROM " TABLE " WHERE id")
	- count_in_segment (begin, end, "execute error:", "");

      printf ("  broker: execute=%d, cursor_close=%d\n", execs, st.count);
      snprintf (name, sizeof (name), "%s: broker execute == %d", tag, iters);
      snprintf (detail, sizeof (detail), "execute=%d", execs);
      check (name, execs == iters, detail);
      snprintf (name, sizeof (name), "%s: broker cursor_close 0 (re-execute supersedes)", tag);
      snprintf (detail, sizeof (detail), "cursor_close=%d", st.count);
      check (name, st.count == 0, detail);
    }
  else
    {
      snprintf (name, sizeof (name), "%s: broker log check", tag);
      skip_check (name);
    }
  return ms;
}

/* 3: a holdable cursor keeps fetching after commit; commit sends no cursor_close */
static void
test_holdable_survives_commit (void)
{
  T_CCI_ERROR err;
  int req, res, before = 0, total;
  char detail[1200];

  printf ("\n[SCENARIO:3 holdable survives commit]\n");
  mark ("s3:begin");
  cci_set_autocommit (con, CCI_AUTOCOMMIT_FALSE);

  req = cci_prepare (con, (char *) Q (SCAN_SQL), 0, &err);
  if (req < 0)
    {
      print_err ("prepare", req, &err);
      cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
      return;
    }
  cci_fetch_size (req, 1);	/* fetch from the server after the commit */
  res = cci_execute (req, 0, 0, &err);
  if (res < 0)
    {
      print_err ("execute", res, &err);
    }
  if (next_row (req, &err) > 0)
    {
      before = 1;
    }
  cci_end_tran (con, CCI_TRAN_COMMIT, &err);

  total = drain_all (req, before, &err);
  snprintf (detail, sizeof (detail), "before=%d, total=%d (err %d: %s)", before, total, err.err_code, err.err_msg);
  check ("holdable: fetch reaches all rows after commit", total == ROWS, detail);

  cci_close_query_result (req, &err);
  cci_close_req_handle (req);
  cci_end_tran (con, CCI_TRAN_COMMIT, &err);
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
  expect_no_cursor_close ("s3", "commit / close_req_handle sends no cursor_close");
}

/* 5: close (pending) -> close_req_handle (drops pending) -> a new handle may reuse the id -> full rows */
static void
test_handle_reuse_completeness (int loops)
{
  T_CCI_ERROR err;
  int k, bad = 0;
  char detail[128];

  printf ("\n[SCENARIO:5 handle-id reuse completeness loops=%d]\n", loops);
  mark ("s5:begin");
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);

  for (k = 0; k < loops; k++)
    {
      int ra, rb, ca = -1, cb = -1;

      ra = cci_prepare (con, (char *) Q (SCAN_SQL), 0, &err);
      if (ra >= 0 && cci_execute (ra, 0, 0, &err) >= 0)
	{
	  ca = drain_all (ra, 0, &err);
	}
      if (ra >= 0)
	{
	  cci_close_query_result (ra, &err);	/* pending */
	  cci_close_req_handle (ra);	/* server handle freed -> pending dropped, id reusable */
	}

      rb = cci_prepare (con, (char *) Q (SCAN_SQL), 0, &err);
      if (rb >= 0 && cci_execute (rb, 0, 0, &err) >= 0)
	{
	  cb = drain_all (rb, 0, &err);
	}
      if (rb >= 0)
	{
	  cci_close_query_result (rb, &err);
	  cci_close_req_handle (rb);
	}

      if (ca != ROWS || cb != ROWS)
	{
	  bad++;
	  if (verbose || bad <= 3)
	    {
	      printf ("  [MISMATCH k=%d ca=%d cb=%d expected=%d]\n", k, ca, cb, ROWS);
	    }
	}
    }
  snprintf (detail, sizeof (detail), "%d/%d loops returned incomplete results", bad, loops);
  check ("handle-id reuse: every scan returns all rows", bad == 0, detail);
  expect_no_cursor_close ("s5", "close_req_handle drops the pending close without sending");
}

/* 7: n holdable handles, close one by one: closes 1~4 send nothing, the 5th sends 5 in one request */
static void
test_deferred_batch_timeline (int n)
{
  T_CCI_ERROR err;
  int req[64];
  int i, k, total = 0, timeline_ok = 1;
  char prev[32], cur[32], detail[128];
  CC_STAT st;

  printf ("\n[SCENARIO:7 deferred batch close timeline n=%d]  (expect: closes 1~4 send nothing, the %dth sends %d)\n",
	  n, BATCH_MAX, BATCH_MAX);
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);

  for (i = 0; i < n; i++)
    {
      req[i] = open_point (i + 1, &err);
      if (req[i] < 0)
	{
	  print_err ("open", req[i], &err);
	  for (k = 0; k < i; k++)
	    {
	      cci_close_req_handle (req[k]);
	    }
	  check ("deferred batch: completes without error", 0, "open failed");
	  return;
	}
      next_row (req[i], &err);
    }
  mark ("s7:opened");
  for (i = 0; i < n; i++)
    {
      cci_close_query_result (req[i], &err);
      snprintf (cur, sizeof (cur), "s7:close:%d", i + 1);
      mark (cur);
    }
  for (i = 0; i < n; i++)
    {
      cci_close_req_handle (req[i]);
    }
  mark ("s7:end");

  if (!refresh_log ("s7:end"))
    {
      skip_check ("deferred batch: broker log check");
      return;
    }

  snprintf (prev, sizeof (prev), "s7:opened");
  for (k = 1; k <= n; k++)
    {
      int expect = (k % BATCH_MAX == 0) ? BATCH_MAX : 0;
      int ok;

      snprintf (cur, sizeof (cur), "s7:close:%d", k);
      segment_stat (prev, cur, &st);
      ok = (st.count == expect) && (expect == 0 || (st.groups == 1 && st.distinct == expect));
      timeline_ok &= ok;
      total += st.count;
      printf ("  close #%-2d -> broker cursor_close %d%s\n", k, st.count, ok ? "" : "  <-- unexpected");
      snprintf (prev, sizeof (prev), "%s", cur);
    }
  segment_stat (prev, "s7:end", &st);
  printf ("  close_req_handle -> cursor_close %d (%d pending left, expect dropped without sending)\n",
	  st.count, n % BATCH_MAX);
  check ("deferred batch: every 5th close sends 5 ids in one request, other closes send nothing", timeline_ok,
	 "timeline mismatch (see above)");
  snprintf (detail, sizeof (detail), "total=%d, tail=%d", total, st.count);
  check ("deferred batch: total cursor_close == batches, close_req_handle part 0",
	 total == (n / BATCH_MAX) * BATCH_MAX && st.count == 0, detail);
}

/* 9: multi-result holdable statement; a batch flush after cci_next_result never closes the live next result */
static void
test_next_result_with_flush (void)
{
  T_CCI_ERROR err;
  int req, res, i, read = 0;
  int others[BATCH_MAX];
  char cur[32], detail[1200];
  CC_STAT early, last, before;

  printf ("\n[SCENARIO:9 multi-result next_result + batch flush]  (expect: result 2 all %d rows, flush %d)\n",
	  ROWS, BATCH_MAX);
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
  mark ("s9:begin");

  req = cci_prepare (con, (char *) Q ("SELECT id, val FROM " TABLE " WHERE id = 1; " SCAN_SQL), 0, &err);
  if (req < 0)
    {
      print_err ("prepare", req, &err);
      check ("multi-result: prepare", 0, "prepare failed");
      return;
    }
  cci_fetch_size (req, 1);
  res = cci_execute (req, CCI_EXEC_QUERY_ALL, 0, &err);
  if (res < 0)
    {
      print_err ("execute", res, &err);
      check ("multi-result: execute", 0, "execute failed");
      cci_close_req_handle (req);
      return;
    }
  next_row (req, &err);		/* result 1 */
  res = cci_next_result (req, &err);
  if (res < 0)
    {
      print_err ("next_result", res, &err);
      check ("multi-result: second result exists", 0, "cci_next_result failed");
      cci_close_req_handle (req);
      return;
    }
  if (next_row (req, &err) > 0)	/* the first row of result 2 only */
    {
      read = 1;
    }

  /* close BATCH_MAX other holdable cursors -> one flush */
  mark ("s9:flush:begin");
  for (i = 0; i < BATCH_MAX; i++)
    {
      others[i] = open_point (i + 1, &err);
      if (others[i] >= 0)
	{
	  next_row (others[i], &err);
	  cci_close_query_result (others[i], &err);
	}
      snprintf (cur, sizeof (cur), "s9:close:%d", i + 1);
      mark (cur);
    }

  /* fetch the rest of result 2 from the server (fetch size 1) */
  res = drain_all (req, read, &err);
  snprintf (detail, sizeof (detail), "read=%d (err %d: %s)", res, err.err_code, err.err_msg);
  check ("multi-result: result 2 fetches all rows after the flush", res == ROWS, detail);

  for (i = 0; i < BATCH_MAX; i++)
    {
      if (others[i] >= 0)
	{
	  cci_close_req_handle (others[i]);
	}
    }
  cci_close_req_handle (req);
  mark ("s9:end");

  if (!refresh_log ("s9:end"))
    {
      skip_check ("multi-result: broker log check");
      return;
    }
  segment_stat ("s9:begin", "s9:flush:begin", &before);
  snprintf (cur, sizeof (cur), "s9:close:%d", BATCH_MAX - 1);
  segment_stat ("s9:flush:begin", cur, &early);
  {
    char last_label[32];

    snprintf (last_label, sizeof (last_label), "s9:close:%d", BATCH_MAX);
    segment_stat (cur, last_label, &last);
  }
  printf ("  broker: next_result part %d, closes 1~%d part %d, close %d part %d\n", before.count, BATCH_MAX - 1,
	  early.count, BATCH_MAX, last.count);
  snprintf (detail, sizeof (detail), "cursor_close=%d", before.count);
  check ("multi-result: next_result sends no cursor_close", before.count == 0, detail);
  snprintf (detail, sizeof (detail), "early=%d, last=%d (distinct %d, groups %d)", early.count, last.count,
	    last.distinct, last.groups);
  check ("multi-result: the flush closes only the other 5 cursors (not the multi-result handle)",
	 early.count == 0 && last.count == BATCH_MAX && last.distinct == BATCH_MAX && last.groups == 1, detail);
}

/* ------------------------------------------------------------------ */
/* shard broker                                                        */
/* ------------------------------------------------------------------ */

static int
count_shards (void)
{
  T_CCI_SHARD_INFO *info = NULL;
  T_CCI_ERROR err;
  int n = 0;

  if (cci_get_shard_info (con, &info, &err) < 0 || info == NULL)
    {
      return 0;
    }
  while (n < 64 && info[n].shard_id >= 0)
    {
      n++;
    }
  cci_shard_info_free (info);
  return n;
}

/* execute "SELECT <v> FROM db_root" on a shard and read the row; returns the req handle (<0: error) */
static int
open_value (int shard_id, int v, int *got, T_CCI_ERROR * err)
{
  char sql[64];
  int req, res, ind;

  snprintf (sql, sizeof (sql), "SELECT %d FROM db_root", v);
  req = cci_prepare (con, (char *) sql_on (shard_id, sql), 0, err);
  if (req < 0)
    {
      return req;
    }
  res = cci_execute (req, 0, 0, err);
  if (res >= 0)
    {
      res = cci_cursor (req, 1, CCI_CURSOR_CURRENT, err);
    }
  if (res >= 0)
    {
      res = cci_fetch (req, err);
    }
  if (res >= 0)
    {
      res = cci_get_data (req, 1, CCI_A_TYPE_INT, got, &ind);
    }
  if (res < 0)
    {
      cci_close_req_handle (req);
      return res;
    }
  return req;
}

/* execute BIG_SQL on a shard and read its first row: the result stays open on the CAS, so the proxy keeps
 * the connection on that CAS. returns the req handle (<0: error), *rows: the result size */
static int
open_big (int shard_id, int *rows, T_CCI_ERROR * err)
{
  int req, res;

  req = cci_prepare (con, (char *) sql_on (shard_id, BIG_SQL), 0, err);
  if (req < 0)
    {
      return req;
    }
  res = cci_execute (req, 0, 0, err);
  if (res < 0)
    {
      cci_close_req_handle (req);
      return res;
    }
  *rows = res;
  if (next_row (req, err) <= 0)
    {
      cci_close_req_handle (req);
      return -1;
    }
  return req;
}

/* shard: keep a holdable result open for scenarios 1~9 (see the file header). returns the req handle */
static int
pin_open (void)
{
  T_CCI_ERROR err;
  int req, rows = 0;

  cci_set_autocommit (con, CCI_AUTOCOMMIT_FALSE);
  req = open_big (table_shard, &rows, &err);
  if (req < 0)
    {
      print_err ("pin open", req, &err);
    }
  /* the holdable result outlives the commit and keeps the context on this CAS */
  cci_end_tran (con, CCI_TRAN_COMMIT, &err);
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
  printf ("  shard: pinned to one CAS of shard %d with a holdable result of %d rows\n", table_shard, rows);
  return req;
}

/* 10: autocommit, the connection moves between the CASes of every shard; every 5th close flushes ids of
 *     statements executed on other CASes and the proxy answers them */
static void
test_shard_moving_closes (int loops)
{
  T_CCI_ERROR err;
  int req[256];
  int k, n = 0, bad = 0, errors = 0, got, res;
  char detail[1200];

  printf ("\n[SCENARIO:10 shard: closes while moving across %d shards, loops=%d]\n", num_shards, loops);
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);

  for (k = 0; k < loops && n < 256; k++)
    {
      int shard_id = k % num_shards;

      got = -1;
      req[n] = open_value (shard_id, k, &got, &err);
      if (req[n] < 0)
	{
	  errors++;
	  if (errors <= 3)
	    {
	      print_err ("open", req[n], &err);
	    }
	  continue;
	}
      if (got != k)
	{
	  bad++;
	}
      res = cci_close_query_result (req[n], &err);	/* pending; every 5th flushes */
      if (res < 0)
	{
	  errors++;
	  if (errors <= 3)
	    {
	      print_err ("close_query_result", res, &err);
	    }
	}
      n++;
    }
  for (k = 0; k < n; k++)
    {
      cci_close_req_handle (req[k]);
    }

  got = -1;
  res = open_value (table_shard, 4242, &got, &err);
  if (res >= 0)
    {
      cci_close_req_handle (res);
    }

  snprintf (detail, sizeof (detail), "errors=%d, wrong values=%d", errors, bad);
  check ("shard move: every query and close succeeds with the right value", errors == 0 && bad == 0, detail);
  snprintf (detail, sizeof (detail), "res=%d got=%d (err %d: %s)", res, got, err.err_code, err.err_msg);
  check ("shard move: the connection is still usable", res >= 0 && got == 4242, detail);
}

/* 11, 12: a batch reaches the CAS of a live big result (shard B) with ids of statements of shard A.
 *   11: 4 ids of shard A + 1 id of shard B (the proxy relays only the shard B id)
 *   12: 5 ids of shard A (the proxy answers by itself) */
static void
test_shard_foreign_ids (int only_foreign)
{
  T_CCI_ERROR err;
  int a = table_shard, b = (table_shard + 1) % num_shards;
  int ra[BATCH_MAX], big, own = -1, rows = 0, total, i, got, res;
  int n_foreign = only_foreign ? BATCH_MAX : BATCH_MAX - 1;
  int errors = 0;
  char detail[1200];

  printf ("\n[SCENARIO:%d shard: flush with %d ids of shard %d while a big result of shard %d is live]\n",
	  only_foreign ? 12 : 11, n_foreign, a, b);
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);

  /* results of shard A: small, read and done (autocommit, the context leaves the CAS) */
  for (i = 0; i < n_foreign; i++)
    {
      got = -1;
      ra[i] = open_value (a, 100 + i, &got, &err);
      if (ra[i] < 0 || got != 100 + i)
	{
	  errors++;
	}
      if (!only_foreign && ra[i] >= 0)
	{
	  cci_close_query_result (ra[i], &err);	/* pending: 4 */
	}
    }

  /* a big result of shard B: the context stays on its CAS */
  big = open_big (b, &rows, &err);
  if (big < 0)
    {
      print_err ("big open", big, &err);
      check ("shard foreign ids: open a big result", 0, "open failed");
      for (i = 0; i < n_foreign; i++)
	{
	  if (ra[i] >= 0)
	    {
	      cci_close_req_handle (ra[i]);
	    }
	}
      return;
    }

  if (only_foreign)
    {
      for (i = 0; i < n_foreign; i++)
	{
	  if (ra[i] >= 0 && cci_close_query_result (ra[i], &err) < 0)	/* the 5th flushes */
	    {
	      errors++;
	      print_err ("close_query_result", -1, &err);
	    }
	}
    }
  else
    {
      got = -1;
      own = open_value (b, 7, &got, &err);
      if (own < 0 || got != 7)
	{
	  errors++;
	}
      if (own >= 0 && cci_close_query_result (own, &err) < 0)	/* the 5th: 4 foreign + 1 own */
	{
	  errors++;
	  print_err ("close_query_result", -1, &err);
	}
    }

  total = drain_all (big, 1, &err);
  snprintf (detail, sizeof (detail), "read=%d of %d (err %d: %s)", total, rows, err.err_code, err.err_msg);
  check ("shard foreign ids: the live big result returns every row after the flush", total == rows, detail);

  cci_close_req_handle (big);
  if (own >= 0)
    {
      cci_close_req_handle (own);
    }
  for (i = 0; i < n_foreign; i++)
    {
      if (ra[i] >= 0)
	{
	  cci_close_req_handle (ra[i]);
	}
    }
  cci_end_tran (con, CCI_TRAN_COMMIT, &err);

  got = -1;
  res = open_value (a, 4343, &got, &err);
  if (res >= 0)
    {
      cci_close_req_handle (res);
    }
  snprintf (detail, sizeof (detail), "errors=%d, after: res=%d got=%d (err %d: %s)", errors, res, got, err.err_code,
	    err.err_msg);
  check ("shard foreign ids: no error, the connection moves to another shard afterwards",
	 errors == 0 && res >= 0 && got == 4343, detail);
}

/* 13: a pending close dropped by cci_close_req_handle () must not leave the big result on the CAS (the proxy
 *     would keep the connection there and refuse the other shards) */
static void
test_shard_close_releases_cas (void)
{
  T_CCI_ERROR err;
  int big, rows = 0, k, ok = 0, got, res;
  char detail[1200];

  printf ("\n[SCENARIO:13 shard: close_query_result + close_req_handle of a big holdable result, then other shards]\n");
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
  big = open_big (table_shard, &rows, &err);
  if (big < 0)
    {
      print_err ("big open", big, &err);
      check ("shard close: open a big result", 0, "open failed");
      return;
    }
  cci_close_query_result (big, &err);	/* pending */
  cci_close_req_handle (big);	/* frees the server handle and its result */

  detail[0] = '\0';
  for (k = 1; k < num_shards; k++)
    {
      int sid = (table_shard + k) % num_shards;

      got = -1;
      res = open_value (sid, 500 + sid, &got, &err);
      if (res >= 0)
	{
	  cci_close_req_handle (res);
	}
      if (res >= 0 && got == 500 + sid)
	{
	  ok++;
	}
      else
	{
	  snprintf (detail + strlen (detail), sizeof (detail) - strlen (detail), " shard%d: %d %s", sid, res,
		    err.err_msg);
	}
    }
  check ("shard close: queries on every other shard succeed after the close", ok == num_shards - 1, detail);
}

/* ------------------------------------------------------------------ */

int
main (int argc, char *argv[])
{
  const char *url, *user = "dba", *passwd = "";
  const char *env;
  int iters = 2000;
  int i;
  int pin = -1;
  int setup_res;
  long hold_ms, nohold_ms;
  T_CCI_ERROR err;

  if (argc < 2)
    {
      fprintf (stderr, "usage: %s <url> [user] [password] [iterations] [verbose]\n", argv[0]);
      return 2;
    }
  url = argv[1];
  if (argc >= 3)
    {
      user = argv[2];
    }
  if (argc >= 4)
    {
      passwd = argv[3];
    }
  if (argc >= 5 && atoi (argv[4]) > 0)
    {
      iters = atoi (argv[4]);
    }
  for (i = 2; i < argc; i++)
    {
      if (strcmp (argv[i], "verbose") == 0 || strcmp (argv[i], "-v") == 0)
	{
	  verbose = 1;
	}
    }

  env = getenv ("HOLDABLE_BROKER_LOG_DIR");
  if (env != NULL && env[0] != '\0')
    {
      snprintf (log_dir, sizeof (log_dir), "%s", env);
    }
  else if ((env = getenv ("CUBRID")) != NULL)
    {
      snprintf (log_dir, sizeof (log_dir), "%s/log/broker/sql_log", env);
    }
  snprintf (token, sizeof (token), "%lx", (unsigned long) time (NULL) ^ (unsigned long) getpid ());

  con = cci_connect_with_url ((char *) url, (char *) user, (char *) passwd);
  if (con < 0)
    {
      fprintf (stderr, "[FATAL] connect failed (%d)\n", con);
      return 2;
    }
  cci_set_holdability (con, 1);
  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);

  is_shard = (cci_is_shard (con, &err) == 1);
  if (is_shard)
    {
      env = getenv ("HOLDABLE_SHARD_ID");
      table_shard = (env != NULL) ? atoi (env) : 0;
      num_shards = count_shards ();
    }

  printf ("=== holdable_close_test (CCI) : iters=%d, rows=%d, verbose=%d ===\n", iters, ROWS, verbose);
  printf ("  driver : batch max = %d (deferred batch close needs a PROTOCOL_V13 or later broker)\n", BATCH_MAX);
  printf ("  broker : %s", is_shard ? "shard" : "non-shard\n");
  if (is_shard)
    {
      printf (" (%d shards, test table on shard %d)\n", num_shards, table_shard);
    }

  /* DDL first: it would wait for the catalog the pin reads */
  setup_res = setup ();
  if (is_shard && setup_res == 0)
    {
      pin = pin_open ();
    }

  mark ("begin");
  if (locate_log ())
    {
      printf ("  broker log : %s  (token %s)\n", log_file, token);
    }
  else
    {
      printf ("  broker log : not available -> log checks are skipped (dir '%s', SQL_LOG=ON ?)\n", log_dir);
    }

  if (setup_res == 0)
    {
      hold_ms = point_select_throughput (1, iters);
      nohold_ms = point_select_throughput (0, iters);
      printf ("\n[SUMMARY point-select]\n  holdable     : %ld ms\n  non-holdable : %ld ms\n  delta        : %ld ms"
	      "  (near 0 expected after the improvement, info only)\n", hold_ms, nohold_ms, hold_ms - nohold_ms);

      test_holdable_survives_commit ();
      test_handle_reuse_completeness (iters / 4 > 200 ? iters / 4 : 200);
      test_deferred_batch_timeline (12);
      if (is_shard)
	{
	  /* the shard proxy does not support CAS_FC_NEXT_RESULT (fn_proxy_client_not_supported) */
	  printf ("\n[SCENARIO:9 multi-result next_result + batch flush]  not run: the shard proxy has no next_result\n");
	}
      else
	{
	  test_next_result_with_flush ();
	}
    }

  if (pin >= 0)
    {
      cci_close_req_handle (pin);
    }
  if (is_shard && num_shards >= 2)
    {
      test_shard_moving_closes (num_shards * BATCH_MAX * 4);
      test_shard_foreign_ids (0);
      test_shard_foreign_ids (1);
      test_shard_close_releases_cas ();
    }
  else if (is_shard)
    {
      printf ("\n  shard scenarios 10~12 need 2 or more shards (found %d)\n", num_shards);
    }

  cci_set_autocommit (con, CCI_AUTOCOMMIT_TRUE);
  exec_sql ("DROP TABLE IF EXISTS " TABLE);
  printf ("\n  teardown: %s dropped\n", TABLE);
  cci_disconnect (con, &err);
  free (log_buf);

  printf ("\n=== Result: %d passed, %d failed, %d skipped ===\n", n_pass, n_fail, n_skip);
  return n_fail > 0 ? 1 : 0;
}
