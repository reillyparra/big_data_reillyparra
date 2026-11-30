// =====================================================================
// 01 - SETUP: run ONCE in Neo4j Browser (http://localhost:7474)
//      before starting the Spark consumer.
// =====================================================================

// --- STEP 1: remove the Lab 7 data ---
// Deletes in batches of 10,000 so Neo4j does not run out of memory.
// ":auto" prefix is required in Neo4j Browser.
:auto MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS;

// --- STEP 2: remove the Lab 7 constraints ---
DROP CONSTRAINT user_id IF EXISTS;
DROP CONSTRAINT item_id IF EXISTS;

// --- STEP 3: constraints of the final project (node keys for MERGE + indexes) ---
CREATE CONSTRAINT fp_user_id   IF NOT EXISTS FOR (u:User)   REQUIRE u.user_id   IS UNIQUE;
CREATE CONSTRAINT fp_song_id   IF NOT EXISTS FOR (s:Song)   REQUIRE s.song_id   IS UNIQUE;
CREATE CONSTRAINT fp_artist_id IF NOT EXISTS FOR (a:Artist) REQUIRE a.artist_id IS UNIQUE;
CREATE CONSTRAINT fp_album_id  IF NOT EXISTS FOR (al:Album) REQUIRE al.album_id IS UNIQUE;
CREATE CONSTRAINT fp_genre     IF NOT EXISTS FOR (g:Genre)  REQUIRE g.name      IS UNIQUE;
CREATE CONSTRAINT fp_window_id IF NOT EXISTS FOR (w:Window) REQUIRE w.window_id IS UNIQUE;
CREATE INDEX fp_listened_event IF NOT EXISTS FOR ()-[r:LISTENED]-() ON (r.event_id);
CREATE INDEX fp_skipped_event  IF NOT EXISTS FOR ()-[r:SKIPPED]-()  ON (r.event_id);

// --- STEP 4: check (must show the 6 fp_ constraints) ---
SHOW CONSTRAINTS;

// ---------------------------------------------------------------------
// RESET before recording the video (graph is small, one line is enough)
// ---------------------------------------------------------------------
// MATCH (n) DETACH DELETE n;
