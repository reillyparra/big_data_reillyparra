// =====================================================================
// 02 - VALIDATION / DEMO QUERIES (Neo4j Browser)
//      Run them while the producer and the consumer are running:
//      the numbers grow on every execution.
// =====================================================================

// Q1. How many nodes per label?  (re-run)
MATCH (n)
RETURN labels(n)[0] AS label, count(*) AS total
ORDER BY total DESC;

// Q2. How many relationships per type?
MATCH ()-[r]->()
RETURN type(r) AS relationship, count(*) AS total
ORDER BY total DESC;

// Q3. Last 15 events persisted (real-time evidence)
MATCH (u:User)-[r:LISTENED|SKIPPED]->(s:Song)-[:BY]->(a:Artist)
RETURN r.ts AS time, u.name AS user, type(r) AS action, s.title AS song, a.name AS artist,
       r.seconds_played AS seconds
ORDER BY time DESC
LIMIT 15;

// Q4. Top 10 most played songs
MATCH (:User)-[l:LISTENED]->(s:Song)-[:BY]->(a:Artist)
RETURN s.title AS song, a.name AS artist, count(l) AS plays
ORDER BY plays DESC
LIMIT 10;

// Q5. Plays, skips and likes per artist (GROUP BY style aggregation)
MATCH (s:Song)-[:BY]->(a:Artist)
RETURN a.name AS artist,
       sum(COUNT { (:User)-[:LISTENED]->(s) }) AS plays,
       sum(COUNT { (:User)-[:SKIPPED]->(s) })  AS skips,
       sum(COUNT { (:User)-[:LIKED]->(s) })    AS likes
ORDER BY plays DESC;

// Q6. Skip rate per genre
MATCH (s:Song)-[:IN_GENRE]->(g:Genre)
WITH g.name AS genre,
     sum(COUNT { (:User)-[:LISTENED]->(s) }) AS plays,
     sum(COUNT { (:User)-[:SKIPPED]->(s) })  AS skips
WHERE plays + skips > 0
RETURN genre, plays, skips, round(100.0 * skips / (plays + skips), 1) AS skip_rate_pct
ORDER BY skip_rate_pct DESC;

// Q7. Most played album
MATCH (:User)-[l:LISTENED]->(:Song)-[:FROM_ALBUM]->(al:Album)-[:RELEASED_BY]->(a:Artist)
RETURN al.title AS album, al.year AS year, a.name AS artist, count(l) AS plays
ORDER BY plays DESC;

// Q8. Trending songs in the most recent 1-minute window (Spark query B - tumbling window)
MATCH (w:Window {type: 'song_1m_tumbling'})
WITH w ORDER BY w.start DESC LIMIT 1
MATCH (s:Song)-[st:STATS_IN]->(w)
RETURN w.start AS window_start, s.title AS song, st.plays AS plays, st.skips AS skips,
       st.likes AS likes, st.listeners AS listeners, st.skip_rate AS skip_rate
ORDER BY plays DESC
LIMIT 5;

// Q9. Genre activity over time (Spark query C - sliding 5-minute windows every 1 minute)
MATCH (g:Genre)-[st:GENRE_STATS_IN]->(w:Window)
RETURN w.start AS window_start, w.end AS window_end, g.name AS genre,
       st.events AS events, st.listen_minutes AS minutes_listened, st.skip_rate AS skip_rate
ORDER BY window_start DESC, events DESC
LIMIT 20;

// Q10. Recommendations: songs liked by users with similar taste to U001
MATCH (me:User {user_id: 'U001'})-[:LIKED]->(:Song)<-[:LIKED]-(other:User)-[:LIKED]->(rec:Song)
WHERE NOT (me)-[:LIKED]->(rec) AND me <> other
MATCH (rec)-[:BY]->(a:Artist)
RETURN rec.title AS recommended_song, a.name AS artist, count(DISTINCT other) AS score
ORDER BY score DESC
LIMIT 5;

// Q11. Who listens to Fleetwood Mac - "Isn't It Midnight"?
MATCH (u:User)-[l:LISTENED]->(s:Song {title: "Isn't It Midnight"})
RETURN u.name AS user, u.country AS country, count(l) AS times
ORDER BY times DESC;

// Q12. GRAPH VIEW for the screenshot (switch to the "Graph" tab in Neo4j Browser)
MATCH p = (:User)-[:LIKED]->(:Song)-[:BY]->(:Artist)
RETURN p
LIMIT 60;

// Q13. Catalog graph: artists -> albums -> songs -> genres
MATCH p = (g:Genre)<-[:IN_GENRE]-(s:Song)-[:FROM_ALBUM]->(al:Album)-[:RELEASED_BY]->(a:Artist)
RETURN p;
