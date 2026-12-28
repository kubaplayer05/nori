//! Playlists kept downloaded: the songs each held when last seen, and which downloads keeping one
//! brought. A song leaving a kept playlist goes from the downloads only when keeping brought it and no
//! kept playlist holds it any more; one downloaded by itself stays. The mixes kept downloaded are one more
//! entry among them ([`MIXES`]), so a song moves between a mix and a playlist without being fetched again.

use std::collections::HashSet;

use rusqlite::Connection;

use crate::transfers::DownloadQueued;

/// What downloading a kept playlist, or bringing the kept ones up to date, did: the downloads queued,
/// and the songs that left them to go from the downloads.
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "ffi", derive(uniffi::Record))]
pub struct KeptChange {
    pub queued: DownloadQueued,
    pub gone: Vec<nori_model::ItemKey>,
}

impl KeptChange {
    /// Takes in `other`, a further playlist's change.
    pub fn add(&mut self, other: KeptChange) {
        self.queued.fresh.extend(other.queued.fresh);
        self.queued.again.extend(other.queued.again);
        self.gone.extend(other.gone);
    }
}

/// Why the kept playlists are looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "ffi", derive(uniffi::Enum))]
pub enum KeptCheck {
    /// A session opened: looked at.
    Opened,
    /// The app came back in sight: looked at unless that was done in the last [`RECHECK_MS`].
    Shown,
}

/// What the mixes kept downloaded are kept as: one entry beside the playlists, holding the songs of all of
/// them. No playlist of a source has this id.
pub const MIXES: &str = "nori-mixes";

/// How long after a look at the kept playlists coming back in sight looks again.
pub const RECHECK_MS: i64 = 30 * 60 * 1000;

/// Whether `check` looks at the kept playlists, last looked at `last_ms` (None: not yet), at `now_ms`.
pub fn check_due(check: KeptCheck, last_ms: Option<i64>, now_ms: i64) -> bool {
    check == KeptCheck::Opened || last_ms.is_none_or(|t| now_ms < t || now_ms - t >= RECHECK_MS)
}

/// Keeps playlist `id` downloaded, holding `songs`, of which keeping brought `brought` into the
/// downloads. The songs it held before and holds no more that are to go are returned.
pub fn keep(c: &mut Connection, id: &str, songs: &[String], brought: &[String]) -> rusqlite::Result<Vec<String>> {
    keep_named(c, id, None, songs, brought)
}

/// [`keep`], also storing `name` when known so the playlist stays readable offline.
pub fn keep_named(c: &mut Connection, id: &str, name: Option<&str>, songs: &[String], brought: &[String]) -> rusqlite::Result<Vec<String>> {
    apply(c, Update::Keep { id: id.into(), name: name.map(str::to_owned), songs: songs.to_vec(), brought: brought.to_vec() })
}

/// Playlist `id` is no more. Remove its downloads that no other kept playlist holds.
pub fn vanished(c: &mut Connection, id: &str) -> rusqlite::Result<Vec<String>> {
    apply(c, Update::Vanished(id.into()))
}

/// One kept playlist's latest membership. A playlist may still exist with no songs.
pub enum Update {
    Keep { id: String, name: Option<String>, songs: Vec<String>, brought: Vec<String> },
    Vanished(String),
}

/// Apply an individual download or local edit, including its removals, at once.
pub fn apply(c: &mut Connection, update: Update) -> rusqlite::Result<Vec<String>> {
    let tx = c.transaction()?;
    let left = membership(&tx, update)?;
    let gone = unheld(&tx, left)?;
    tx.commit()?;
    Ok(gone)
}

/// Save each answer before the next network wait so it cannot overwrite a newer local edit.
/// Leave ownership in place until the other playlists have answered.
pub fn record(c: &mut Connection, update: Update) -> rusqlite::Result<()> {
    let tx = c.transaction()?;
    membership(&tx, update)?;
    tx.commit()
}

/// A download brought by a playlist and now held by none is pending removal. Reconcile from
/// the database so a later sync can finish an interrupted one, even if a playlist disappeared.
pub fn finish(c: &mut Connection) -> rusqlite::Result<Vec<String>> {
    let tx = c.transaction()?;
    let mut gone: Vec<String> = nori_db::decoded(
        tx.prepare_cached(
            "DELETE FROM kept_brought WHERE server=sid()
               AND NOT EXISTS (SELECT 1 FROM kept_songs WHERE server=sid() AND song=kept_brought.song)
             RETURNING song",
        )?.query_map([], |r| r.get(0))?,
        "kept playlists",
    )?;
    tx.commit()?;
    gone.sort_unstable();
    Ok(gone)
}

fn membership(c: &Connection, update: Update) -> rusqlite::Result<Vec<String>> {
    match update {
        Update::Keep { id, name, songs, brought } => {
            c.execute(
                "INSERT INTO kept_playlists(server, id, name) VALUES(sid(), ?1, ?2) ON CONFLICT(server, id) DO UPDATE SET name=coalesce(excluded.name, kept_playlists.name)",
                rusqlite::params![id, name],
            )?;
            follow(c, &id, &songs, &brought)
        }
        Update::Vanished(id) => {
            let left = follow(c, &id, &[], &[])?;
            c.execute("DELETE FROM kept_playlists WHERE server=sid() AND id=?1", [id])?;
            Ok(left)
        }
    }
}

/// The playlists kept downloaded. One holding songs none of which is downloaded or queued any more (its
/// downloads were removed) is let go first.
pub fn kept(c: &mut Connection) -> rusqlite::Result<Vec<String>> {
    let tx = c.transaction()?;
    let removed: Vec<String> = tx
        .prepare_cached(
            "SELECT p.id FROM kept_playlists p WHERE p.server=sid() AND p.id<>?1
               AND EXISTS (SELECT 1 FROM kept_songs k WHERE k.server=sid() AND k.playlist=p.id)
               AND NOT EXISTS (SELECT 1 FROM kept_songs k JOIN downloads d ON d.server=sid() AND d.id=k.song WHERE k.server=sid() AND k.playlist=p.id)",
        )?
        .query_map([MIXES], |r| r.get(0))
        .and_then(|rows| nori_db::decoded(rows, "kept playlists"))?;
    for id in removed {
        // Only release this playlist's songs. Another sync may still be checking its departures.
        let left = membership(&tx, Update::Vanished(id))?;
        unheld(&tx, left)?;
    }
    let ids = nori_db::decoded(tx.prepare_cached("SELECT id FROM kept_playlists WHERE server=sid() AND id<>?1 ORDER BY id")?.query_map([MIXES], |r| r.get(0))?, "kept playlists")?;
    tx.commit()?;
    Ok(ids)
}

/// The songs the kept mixes hold; None while no mix is kept.
pub fn mixes(c: &Connection) -> rusqlite::Result<Option<HashSet<String>>> {
    let any = c.prepare_cached("SELECT 1 FROM kept_playlists WHERE server=sid() AND id=?1")?.exists([MIXES])?;
    if !any {
        return Ok(None);
    }
    let mut st = c.prepare_cached("SELECT song FROM kept_songs WHERE server=sid() AND playlist=?1")?;
    let rows = st.query_map([MIXES], |r| r.get::<_, String>(0))?;
    Ok(Some(nori_db::decoded(rows, "kept mixes")?.into_iter().collect()))
}

/// A song's download as the mixes' size counts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Saved {
    /// Not in the downloads.
    No,
    /// Downloaded by itself or for a kept playlist: it stays whatever the mixes do.
    Apart,
    /// Here for the mixes alone, with the bytes its finished file takes (0 while it is on its way).
    ForMixes(u64),
}

/// Why `song` is in the downloads.
pub fn saved(c: &Connection, song: &str) -> rusqlite::Result<Saved> {
    use rusqlite::OptionalExtension;
    let row = c
        .prepare_cached(
            "SELECT CASE WHEN done THEN coalesce(size, 0) ELSE 0 END,
                    EXISTS (SELECT 1 FROM kept_brought WHERE server=sid() AND song=?1)
                    AND NOT EXISTS (SELECT 1 FROM kept_songs WHERE server=sid() AND song=?1 AND playlist<>?2)
             FROM downloads WHERE server=sid() AND id=?1",
        )?
        .query_row([song, MIXES], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)))
        .optional()?;
    Ok(match row {
        None => Saved::No,
        Some((bytes, true)) => Saved::ForMixes(bytes.max(0) as u64),
        Some((_, false)) => Saved::Apart,
    })
}

/// The songs of `ids` the mixes brought, now asked for by hand: they stay when they leave the mixes.
pub fn asked_for<'a>(c: &mut Connection, ids: impl IntoIterator<Item = &'a nori_model::ItemKey>) -> rusqlite::Result<()> {
    let any = c.prepare_cached(concat!("SELECT 1 FROM kept_playlists WHERE server ", nori_db::in_profile!(), " AND id=?1"))?.exists([MIXES])?;
    if !any {
        return Ok(());
    }
    let tx = c.transaction()?;
    {
        let mut own = tx.prepare_cached(
            "DELETE FROM kept_brought WHERE server=coalesce(?1, sid()) AND song=?2
               AND EXISTS (SELECT 1 FROM kept_songs k WHERE k.server=kept_brought.server AND k.song=?2 AND k.playlist=?3)",
        )?;
        for id in ids {
            let (source, song) = nori_db::key_params(id);
            own.execute(rusqlite::params![source, song, MIXES])?;
        }
    }
    tx.commit()
}

/// The unfinished downloads only the mixes asked for, of each of the profile's sources.
pub fn mixes_pending(c: &Connection) -> rusqlite::Result<Vec<nori_model::ItemKey>> {
    let mut st = c.prepare_cached(concat!(
        "SELECT nullif(d.server, sid()), d.id FROM kept_songs m JOIN downloads d ON d.server=m.server AND d.id=m.song
         WHERE m.server ", nori_db::in_profile!(), " AND m.playlist=?1 AND d.done=0
           AND EXISTS (SELECT 1 FROM kept_brought b WHERE b.server=d.server AND b.song=d.id)
           AND NOT EXISTS (SELECT 1 FROM kept_songs k WHERE k.server=d.server AND k.song=d.id AND k.playlist<>?1)"
    ))?;
    let rows = st.query_map([MIXES], |r| nori_db::key_of(r, 0))?;
    nori_db::decoded(rows, "kept mixes")
}

/// Playlist `id` holds `songs` now; `brought` came into the downloads with it. Returns the songs that left it.
fn follow(c: &Connection, id: &str, songs: &[String], brought: &[String]) -> rusqlite::Result<Vec<String>> {
    let now: HashSet<&str> = songs.iter().map(String::as_str).collect();
    let held: Vec<String> = nori_db::decoded(c.prepare_cached("SELECT song FROM kept_songs WHERE server=sid() AND playlist=?1")?.query_map([id], |r| r.get(0))?, "kept playlists")?;
    let mut leave = c.prepare_cached("DELETE FROM kept_songs WHERE server=sid() AND playlist=?1 AND song=?2")?;
    let left: Vec<String> = held.into_iter().filter(|s| !now.contains(s.as_str())).collect();
    for song in &left {
        leave.execute([id, song])?;
    }
    let mut hold = c.prepare_cached("INSERT INTO kept_songs(server, playlist, song, at) VALUES(sid(), ?1, ?2, ?3) ON CONFLICT(server, playlist, song) DO UPDATE SET at=excluded.at")?;
    for (at, song) in songs.iter().enumerate() {
        hold.execute(rusqlite::params![id, song, at as i64])?;
    }
    let mut bring = c.prepare_cached("INSERT OR IGNORE INTO kept_brought(server, song) VALUES(sid(), ?1)")?;
    for song in brought {
        bring.execute([song])?;
    }
    Ok(left)
}

fn unheld(c: &Connection, left: Vec<String>) -> rusqlite::Result<Vec<String>> {
    let mut unbring = c.prepare_cached(
        "DELETE FROM kept_brought WHERE server=sid() AND song=?1
           AND NOT EXISTS (SELECT 1 FROM kept_songs WHERE server=sid() AND song=?1)",
    )?;
    let mut gone = Vec::new();
    for song in left {
        if unbring.execute([&song])? > 0 {
            gone.push(song);
        }
    }
    Ok(gone)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn downloaded(c: &Connection, songs: &[&str]) {
        songs.iter().for_each(|s| _ = c.execute("INSERT INTO downloads(server, id, ts) VALUES(sid(), ?1, 0)", [s]).unwrap());
    }

    #[test]
    fn a_song_leaving_goes_only_if_keeping_brought_it_and_nothing_kept_holds_it() {
        let mut c = nori_db::open("", "s").unwrap();
        downloaded(&c, &["a", "b", "c", "own", "shared"]);
        // "own" was downloaded before the playlists were kept.
        assert_eq!(keep(&mut c, "p", &ids(&["a", "b", "own", "shared"]), &ids(&["a", "b", "shared"])).unwrap(), Vec::<String>::new());
        assert_eq!(keep(&mut c, "q", &ids(&["shared"]), &[]).unwrap(), Vec::<String>::new());
        assert_eq!(kept(&mut c).unwrap(), ["p", "q"]);
        assert_eq!(keep(&mut c, "p", &ids(&["b", "c"]), &ids(&["c"])).unwrap(), ["a"], "own stays, shared is q's too");
        assert_eq!(keep(&mut c, "q", &[], &[]).unwrap(), ["shared"], "brought by p, held by neither now");
        assert_eq!(vanished(&mut c, "p").unwrap(), ["b", "c"]);
        assert_eq!(kept(&mut c).unwrap(), ["q"], "empty, q stays kept");
    }

    #[test]
    fn a_vanished_playlist_can_pass_a_download_to_another_in_the_same_sync() {
        let mut c = nori_db::open("", "s").unwrap();
        downloaded(&c, &["moved", "shared", "own"]);
        keep(&mut c, "p", &ids(&["moved", "shared", "own"]), &ids(&["moved", "shared"])).unwrap();
        keep(&mut c, "q", &ids(&["shared"]), &[]).unwrap();

        let q = Update::Keep { id: "q".into(), name: None, songs: ids(&["moved", "own"]), brought: vec![] };
        record(&mut c, Update::Vanished("p".into())).unwrap();
        record(&mut c, q).unwrap();
        assert_eq!(finish(&mut c).unwrap(), ["shared"]);
        assert_eq!(kept(&mut c).unwrap(), ["q"]);
        assert_eq!(vanished(&mut c, "q").unwrap(), ["moved"], "the separate download stays");
    }

    #[test]
    fn the_mixes_are_kept_beside_the_playlists() {
        let mut c = nori_db::open("", "s").unwrap();
        assert_eq!(mixes(&c).unwrap(), None);
        downloaded(&c, &["mix", "both", "own"]);
        c.execute("UPDATE downloads SET done=1, size=7 WHERE id<>'own'", []).unwrap();
        keep(&mut c, MIXES, &ids(&["mix", "both", "own"]), &ids(&["mix", "both"])).unwrap();
        keep(&mut c, "p", &ids(&["both"]), &[]).unwrap();
        assert_eq!(kept(&mut c).unwrap(), ["p"], "no playlist to ask a source for");
        assert_eq!(["mix", "both", "own", "none"].map(|s| saved(&c, s).unwrap()), [Saved::ForMixes(7), Saved::Apart, Saved::Apart, Saved::No]);

        assert_eq!(keep(&mut c, MIXES, &[], &[]).unwrap(), ["mix"], "p holds one, the other was downloaded by itself");
        assert_eq!(vanished(&mut c, "p").unwrap(), ["both"]);
        c.execute("DELETE FROM downloads", []).unwrap();
        keep(&mut c, MIXES, &ids(&["mix"]), &ids(&["mix"])).unwrap();
        assert!(kept(&mut c).unwrap().is_empty());
        assert_eq!(mixes(&c).unwrap(), Some(HashSet::from(["mix".to_string()])), "removing its downloads does not let the mixes go");
    }

    #[test]
    fn a_song_of_the_mixes_downloaded_by_hand_stays() {
        let mut c = nori_db::open("", "s").unwrap();
        downloaded(&c, &["mix", "asked", "p"]);
        keep(&mut c, MIXES, &ids(&["mix", "asked"]), &ids(&["mix", "asked"])).unwrap();
        keep(&mut c, "p", &ids(&["p"]), &ids(&["p"])).unwrap();
        let own = |s: &[&str]| ids(s).into_iter().map(nori_model::ItemKey::own).collect::<Vec<_>>();
        asked_for(&mut c, &own(&["asked", "p", "none"])).unwrap();
        assert_eq!(mixes_pending(&c).unwrap(), own(&["mix"]));
        assert_eq!(vanished(&mut c, MIXES).unwrap(), ["mix"]);
        assert_eq!(vanished(&mut c, "p").unwrap(), ["p"], "a playlist's songs stay its own");
    }

    #[test]
    fn coming_back_looks_again_at_most_every_half_hour() {
        let now = 10 * RECHECK_MS;
        for (check, last, due) in [
            (KeptCheck::Shown, None, true),
            (KeptCheck::Shown, Some(now - RECHECK_MS + 1), false),
            (KeptCheck::Shown, Some(now - RECHECK_MS), true),
            (KeptCheck::Shown, Some(now + 1), true),
            (KeptCheck::Opened, Some(now), true),
        ] {
            assert_eq!(check_due(check, last, now), due, "{check:?} last {last:?}");
        }
    }

    #[test]
    fn a_playlist_whose_downloads_were_removed_is_let_go() {
        let mut c = nori_db::open("", "s").unwrap();
        downloaded(&c, &["a", "b"]);
        keep(&mut c, "p", &ids(&["a", "b"]), &ids(&["a", "b"])).unwrap();
        c.execute("DELETE FROM downloads WHERE id='a'", []).unwrap();
        assert_eq!(kept(&mut c).unwrap(), ["p"], "one song is still here");
        c.execute("DELETE FROM downloads WHERE id='b'", []).unwrap();
        assert!(kept(&mut c).unwrap().is_empty());
        downloaded(&c, &["a"]);
        keep(&mut c, "q", &ids(&["a"]), &[]).unwrap();
        assert_eq!(keep(&mut c, "q", &[], &[]).unwrap(), Vec::<String>::new(), "a download of its own since p was let go");
    }
}
