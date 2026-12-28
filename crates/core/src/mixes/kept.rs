//! Which songs the mixes keep downloaded while `StoredPrefs::keep_mixes` is on. What may go again is
//! nori-transfers' (`kept`), as for a kept playlist.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nori_transfers::kept::{self, Saved, Update, MIXES as KEPT};
use nori_transfers::transfers::{expected_bytes, HeldState};

use super::board::MIXES;
use crate::client::{Client, NetResult};
use crate::transfers::KeptChange;
use crate::{Core, ItemKey, Keyed, Song};

pub const KEPT_BYTES: u64 = 2_000_000_000;

/// Whether a mix was drawn anew, and the downloads to make and to remove.
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "ffi", derive(uniffi::Record))]
pub struct KeptMixes {
    pub drawn: bool,
    pub change: KeptChange,
}

/// The songs of `mixes` that fit in `limit`, and those that don't: the first of every mix, then the second of
/// every mix, so each keeps its beginning. Never a provider's: fetching one starts a download on the server.
fn fitting(mixes: &[Vec<Song>], limit: u64, mut cost: impl FnMut(&Song) -> crate::Result<u64>) -> crate::Result<(Vec<Song>, Vec<Song>)> {
    let longest = mixes.iter().map(Vec::len).max().unwrap_or(0);
    let (mut left, mut seen, mut fit, mut over) = (limit, HashSet::new(), Vec::new(), Vec::new());
    for song in (0..longest).flat_map(|at| mixes.iter().filter_map(move |m| m.get(at))) {
        if song.is_provider() || !seen.insert(song.key()) {
            continue;
        }
        let bytes = cost(song)?;
        if bytes <= left {
            left -= bytes;
            fit.push(song.clone());
        } else {
            over.push(song.clone());
        }
    }
    Ok((fit, over))
}

/// About how many bytes downloading `song` at `kbps` (0: the original file) takes. A streaming plugin's
/// song states neither size nor file type; a server's of unknown size may be lossless.
fn estimate(song: &Song, kbps: i32) -> u64 {
    const STREAMED_KBPS: i32 = 256;
    const LOSSLESS_KBPS: i32 = 1_000;
    const UNKNOWN_S: i64 = 300;
    let unsized_kbps = if song.suffix.is_empty() { STREAMED_KBPS } else { LOSSLESS_KBPS };
    match expected_bytes(song.size as i64, song.duration as i64, kbps) {
        0 => expected_bytes(0, if song.duration > 0 { song.duration as i64 } else { UNKNOWN_S }, unsized_kbps) as u64,
        bytes => bytes.max(0) as u64,
    }
}

impl Core {
    fn kept_sources(&self) -> Vec<Option<String>> {
        std::iter::once(None).chain(self.others().into_iter().map(|(id, _)| Some(id))).collect()
    }

    /// None for a source the profile no longer has.
    fn rows_of<R>(&self, source: &Option<String>, f: impl FnOnce(&mut rusqlite::Connection) -> rusqlite::Result<R>) -> crate::Result<Option<R>> {
        Ok(match source {
            None => Some(f(&mut self.db.lock())?),
            Some(id) => self.source(id).map(|c| f(&mut c.core.db.lock())).transpose()?,
        })
    }

    fn mixes_held(&self) -> crate::Result<HashMap<Option<String>, HashSet<String>>> {
        self.kept_sources().into_iter().map(|source| Ok((source.clone(), self.rows_of(&source, |c| kept::mixes(c))?.flatten().unwrap_or_default()))).collect()
    }

    /// None until every mix is drawn.
    fn mixes_drawn(&self) -> Option<Vec<Vec<Song>>> {
        let board = self.board.lock();
        MIXES.iter().map(|spec| board.drawn.get(spec.id).map(|d| d.songs.clone())).collect()
    }

    /// Nothing changes while a mix is not drawn: its songs would be taken for gone.
    fn keep_mixes(&self, limit: u64) -> crate::Result<KeptChange> {
        let Some(mut drawn) = self.mixes_drawn() else { return Ok(KeptChange::default()) };
        let mut held = self.mixes_held()?;
        for mix in &mut drawn {
            mix.retain(|s| held.contains_key(&s.source) && self.rules_of(&s.source).is_some_and(|r| r.downloads));
        }
        let kbps = self.session.settings.in_effect(|p| p.download.bit_rate);
        let (songs, over) = fitting(&drawn, limit, |song| {
            Ok(match self.rows_of(&song.source, |c| kept::saved(c, &song.id))? {
                Some(Saved::Apart) => 0,
                Some(Saved::ForMixes(bytes)) if bytes > 0 => bytes,
                // Removed by hand or for room: it stays out until it leaves the mixes.
                Some(Saved::No) if held[&song.source].contains(&song.id) => 0,
                _ => estimate(song, kbps),
            })
        })?;
        let new = {
            let downloads = self.downloads.held();
            songs.iter().filter(|s| !held[&s.source].contains(&s.id) && downloads.state(&s.key()) == HeldState::Absent).cloned().collect::<Vec<_>>()
        };
        let queued = if new.is_empty() { Default::default() } else { self.queue_kept(new)? };
        let mut change = KeptChange { queued, gone: Vec::new() };
        for (source, before) in held.drain() {
            let now: Vec<String> = songs.iter().filter(|s| s.source == source).map(|s| s.id.clone()).collect();
            let trimmed: Vec<String> = over.iter().filter(|s| s.source == source && before.contains(&s.id)).map(|s| s.id.clone()).collect();
            if trimmed.is_empty() && now.len() == before.len() && now.iter().all(|id| before.contains(id)) {
                continue;
            }
            // Its file was larger than estimated. Forgotten, it would be estimated small and fetched again.
            let remembered: Option<Vec<String>> = (!trimmed.is_empty()).then(|| now.iter().cloned().chain(trimmed).collect());
            let brought = change.queued.fresh.iter().filter(|k| k.source == source).map(|k| k.id.clone()).collect();
            let keep = Update::Keep { id: KEPT.into(), name: None, songs: now, brought };
            let gone = self.rows_of(&source, |c| {
                let gone = kept::apply(c, keep)?;
                if let Some(songs) = remembered {
                    kept::keep(c, KEPT, &songs, &[])?;
                }
                Ok(gone)
            })?;
            let gone = gone.unwrap_or_default();
            change.gone.extend(gone.into_iter().map(|id| ItemKey { source: source.clone(), id }));
        }
        Ok(change)
    }

    fn release_mixes(&self) -> crate::Result<KeptChange> {
        let mut change = KeptChange::default();
        for source in self.kept_sources() {
            let gone = self.rows_of(&source, |c| if kept::mixes(c)?.is_some() { kept::vanished(c, KEPT) } else { Ok(Vec::new()) })?;
            change.gone.extend(gone.into_iter().flatten().map(|id| ItemKey { source: source.clone(), id }));
        }
        Ok(change)
    }

    fn keeps_mixes(&self) -> bool {
        self.session.settings.in_effect(|p| p.keep_mixes && p.taste_model)
    }
}

#[cfg_attr(feature = "ffi", uniffi::export)]
impl Core {
    /// The unfinished downloads only the kept mixes asked for, which a client's own downloader holds on a
    /// metered network.
    pub fn kept_mixes_pending(&self) -> crate::Result<Vec<ItemKey>> {
        Ok(kept::mixes_pending(&self.db.lock())?)
    }
}

#[cfg_attr(feature = "ffi", uniffi::export)]
impl Client {
    /// Brings the kept mixes up to date. Changes nothing on a metered network. Switched off, it lets go of
    /// what keeping brought, on any network.
    pub async fn kept_mixes_sync(&self) -> NetResult<KeptMixes> {
        // The members' too: their kept playlists share the rows. In one order, so two groups can't deadlock.
        let mut locks: Vec<_> = std::iter::once(self.core.kept_sync.clone()).chain(self.core.others().into_iter().map(|(_, c)| c.core.kept_sync.clone())).collect();
        locks.sort_by_key(|l| Arc::as_ptr(l) as usize);
        locks.dedup_by(|a, b| Arc::ptr_eq(a, b));
        let mut taken = Vec::with_capacity(locks.len());
        for lock in &locks {
            taken.push(lock.lock().await);
        }
        if !self.core.keeps_mixes() {
            return Ok(KeptMixes { drawn: false, change: self.core.release_mixes()? });
        }
        if !self.free_network() || !self.mixes_anywhere() {
            return Ok(KeptMixes::default());
        }
        let drawn = self.mix_warm_all().await;
        // Drawing may have waited for the server: switched off meanwhile, nothing is brought.
        let change = if self.core.keeps_mixes() { self.core.keep_mixes(KEPT_BYTES)? } else { self.core.release_mixes()? };
        Ok(KeptMixes { drawn, change })
    }
}

impl Client {
    fn free_network(&self) -> bool {
        self.transport.network() == crate::transport::Network::Unmetered && !self.offline_mode()
    }

    /// Whether the mixes stay as they are past their day: without a free network, a new draw would show
    /// songs that can't be fetched in place of those that are here.
    pub(crate) fn mixes_stand(&self) -> bool {
        self.core.keeps_mixes()
            && !self.free_network()
            && self.core.mixes_drawn().is_some()
            && self.core.mixes_held().is_ok_and(|held| held.values().any(|songs| !songs.is_empty()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::tests::{block, client, Fake};
    use crate::client::NetProfile;
    use crate::mixes::board::Drawn;

    const MB: u64 = 1_000_000;

    fn song(id: &str) -> Song {
        Song { id: id.into(), title: id.into(), size: 10 * MB, duration: 200, ..Default::default() }
    }

    fn songs(ids: &[&str]) -> Vec<Song> {
        ids.iter().map(|id| song(id)).collect()
    }

    fn own(ids: &[&str]) -> Vec<ItemKey> {
        ids.iter().copied().map(ItemKey::own).collect()
    }

    fn draw(c: &Client, at: usize, songs: Vec<Song>) {
        let spec = &MIXES[at];
        let period = spec.period(crate::library::local_epoch_day());
        let mut board = c.core.board.lock();
        board.drawn.insert(spec.id, Drawn { songs, period, generation: 0, before: Vec::new(), fallback: true });
    }

    fn switch(c: &Client, on: bool) {
        c.core.session.settings.edit_by_name("keepMixes", if on { "true" } else { "false" }).unwrap();
    }

    /// A profile with the switch on, its first mix holding `ids` and the others drawn empty.
    fn keeping(ids: &[&str]) -> (Arc<Client>, Arc<Fake>) {
        let (c, wire) = client(NetProfile { url: "http://nd".into(), ..Default::default() });
        c.core.set_rules(crate::browse::ProfileRules { account: true, mixes: true, downloads: true, ..c.core.rules() });
        c.core.session.settings.open("").unwrap();
        (1..MIXES.len()).for_each(|at| draw(&c, at, Vec::new()));
        draw(&c, 0, songs(ids));
        switch(&c, true);
        (c, wire)
    }

    fn sync(c: &Client) -> KeptChange {
        block(c.kept_mixes_sync()).unwrap().change
    }

    fn synced(c: &Client) -> (Vec<ItemKey>, Vec<ItemKey>) {
        let mut change = sync(c);
        c.core.download_settle(change.queued.fresh.clone(), vec![true; change.queued.fresh.len()]).unwrap();
        c.core.download_settle(change.gone.clone(), vec![false; change.gone.len()]).unwrap();
        change.gone.sort();
        (change.queued.fresh, change.gone)
    }

    #[test]
    fn switched_off_nothing_is_kept_and_switching_off_lets_go() {
        let (c, wire) = keeping(&["a", "own"]);
        switch(&c, false);
        assert_eq!(block(c.kept_mixes_sync()).unwrap(), KeptMixes::default());
        assert_eq!(c.core.download_counts().pending, 0);
        assert!(wire.asked().is_empty());

        c.core.download_queue(songs(&["own"])).unwrap();
        switch(&c, true);
        assert_eq!(synced(&c), (own(&["a"]), vec![]));
        assert_eq!(sync(&c), KeptChange::default(), "unchanged");
        switch(&c, false);
        *wire.metered.lock() = true;
        assert_eq!(synced(&c), (vec![], own(&["a"])), "on any network");
        assert_eq!(sync(&c), KeptChange::default());
        assert_eq!(c.core.download_held(&own(&["a", "own"])), [HeldState::Absent, HeldState::Pending]);

        switch(&c, true);
        c.core.session.settings.edit_by_name("tasteModel", "false").unwrap();
        *wire.metered.lock() = false;
        assert_eq!(sync(&c), KeptChange::default(), "without a listening history there are no mixes");
    }

    #[test]
    fn a_changed_mix_swaps_its_songs() {
        let (c, _) = keeping(&["a", "b"]);
        draw(&c, 1, songs(&["b", "c"]));
        assert_eq!(synced(&c), (own(&["a", "b", "c"]), vec![]), "each song once");
        draw(&c, 0, songs(&["c", "d"]));
        assert_eq!(synced(&c), (own(&["d"]), own(&["a"])), "b is in the other mix still");
        c.core.board.lock().drawn.remove(MIXES[0].id);
        assert_eq!(c.core.keep_mixes(KEPT_BYTES).unwrap(), KeptChange::default(), "a mix that is not drawn says nothing of its songs");
    }

    #[test]
    fn downloads_made_by_hand_and_kept_playlists_survive() {
        let (c, _) = keeping(&["before", "after", "kept", "later", "mix"]);
        c.core.download_queue(songs(&["before"])).unwrap();
        c.core.download_playlist("p".into(), songs(&["kept"])).unwrap();
        assert_eq!(synced(&c).0, own(&["after", "later", "mix"]));
        assert!(c.core.download_queue(songs(&["after"])).unwrap().fresh.is_empty());
        c.core.download_playlist("q".into(), songs(&["later"])).unwrap();
        draw(&c, 0, Vec::new());
        assert_eq!(synced(&c), (vec![], own(&["mix"])));
        assert!(c.core.downloaded_library().unwrap().playlists.iter().all(|p| p.id != KEPT));
        assert_eq!(kept::vanished(&mut c.core.db.lock(), "q").unwrap(), ["later"], "the playlist's from then on");
        assert_eq!(c.core.download_held(&own(&["before", "after"])), [HeldState::Pending, HeldState::Done]);
    }

    #[test]
    fn a_song_removed_by_hand_comes_back_only_with_a_new_mix() {
        let (c, _) = keeping(&["a", "b"]);
        synced(&c);
        c.core.download_settle(own(&["a"]), vec![false]).unwrap();
        assert_eq!(synced(&c), (vec![], vec![]));
        draw(&c, 0, songs(&["b"]));
        assert_eq!(synced(&c), (vec![], own(&["a"])), "said once more, with nothing left to remove");
        draw(&c, 0, songs(&["a", "b"]));
        assert_eq!(synced(&c).0, own(&["a"]));
    }

    #[test]
    fn the_limit_holds_and_every_mix_keeps_its_beginning() {
        let (c, _) = keeping(&["a1", "a2", "a3"]);
        draw(&c, 1, songs(&["b1", "b2", "b3"]));
        let keep = |mb: u64| {
            let change = c.core.keep_mixes(mb * MB).unwrap();
            c.core.download_settle(change.queued.fresh.clone(), vec![true; change.queued.fresh.len()]).unwrap();
            c.core.download_settle(change.gone.clone(), vec![false; change.gone.len()]).unwrap();
            let mut here: Vec<String> = c.core.downloads(true).unwrap().into_iter().map(|s| s.id).collect();
            here.sort();
            here
        };
        assert_eq!(keep(35), ["a1", "a2", "b1"]);
        assert_eq!(keep(35), ["a1", "a2", "b1"]);
        assert_eq!(keep(20), ["a1", "b1"], "a smaller limit lets go of the rest");
        assert_eq!(keep(35), ["a1", "b1", "b2"], "one let go for room stays out while it is in the mixes");
        c.core.download_queue(songs(&["a1"])).unwrap();
        assert_eq!(keep(30), ["a1", "a3", "b1", "b2"], "a song downloaded by hand takes none of the mixes' room");

        c.core.session.settings.edit_by_name("download", "128:opus").unwrap();
        assert_eq!(estimate(&song("x"), 128), 200 * 128 * 125);
        assert_eq!(keep(34), ["a1", "a3", "b1", "b2", "b3"], "three files of 10 MB and one of 3.2");
        assert_eq!(estimate(&Song { suffix: "flac".into(), ..Song::only_id("x".into()) }, 0), 37_500_000, "a server's of unknown size counts as lossless");
        assert_eq!(estimate(&Song { duration: 240, ..Song::only_id("yt-x".into()) }, 0), 7_680_000, "a streaming plugin's does not");
    }

    #[test]
    fn files_larger_than_estimated_are_let_go_once() {
        let (c, _) = keeping(&[]);
        let stream = |id: &str| Song { duration: 200, ..Song::only_id(id.into()) };
        draw(&c, 0, ["a", "b", "c"].map(stream).to_vec());
        let keep = || {
            let change = c.core.keep_mixes(20 * MB).unwrap();
            c.core.download_settle(change.queued.fresh.clone(), vec![true; change.queued.fresh.len()]).unwrap();
            c.core.db.lock().execute("UPDATE downloads SET size=12000000", []).unwrap();
            c.core.download_settle(change.gone.clone(), vec![false; change.gone.len()]).unwrap();
            (change.queued.fresh, change.gone)
        };
        assert_eq!(keep(), (own(&["a", "b", "c"]), vec![]));
        assert_eq!(keep(), (vec![], own(&["b", "c"])));
        assert_eq!(keep(), (vec![], vec![]), "not fetched again");
    }

    #[test]
    fn a_failed_song_downloaded_by_hand_stays() {
        let (c, _) = keeping(&["retried", "by hand"]);
        let ids = sync(&c).queued.fresh;
        c.core.downloads.with(|t| ids.iter().for_each(|id| _ = t.followed(id, crate::transfers::FAILED, 0)));
        assert_eq!(c.core.download_retry(songs(&["retried"])).unwrap().again, own(&["retried"]));
        c.core.download_queue(songs(&["by hand"])).unwrap();
        switch(&c, false);
        assert_eq!(sync(&c).gone, own(&["retried"]));
    }

    #[test]
    fn a_metered_network_waits() {
        let (c, wire) = keeping(&["a", "b"]);
        *wire.metered.lock() = true;
        assert_eq!(block(c.kept_mixes_sync()).unwrap(), KeptMixes::default());
        assert_eq!(c.core.download_counts().pending, 0);
        *wire.metered.lock() = false;
        let change = sync(&c);
        assert_eq!(change.queued.fresh, own(&["a", "b"]));
        let mut pending = c.core.kept_mixes_pending().unwrap();
        pending.sort();
        assert_eq!(pending, own(&["a", "b"]));
        c.core.download_queue(songs(&["b"])).unwrap();
        assert_eq!(c.core.kept_mixes_pending().unwrap(), own(&["a"]), "asked for by hand, one goes on over any network");

        *wire.metered.lock() = true;
        draw(&c, 0, songs(&["c"]));
        assert_eq!(sync(&c), KeptChange::default(), "nothing is removed before its replacement can come");
        *wire.metered.lock() = false;
        c.core.session.settings.edit_by_name("offlineMode", "true").unwrap();
        assert_eq!(sync(&c), KeptChange::default());
    }

    #[test]
    fn kept_mixes_stand_until_the_next_free_network() {
        let (c, wire) = keeping(&["a"]);
        let yesterday = |c: &Client| c.core.board.lock().drawn.values_mut().for_each(|d| d.period -= 1);
        let shown = || c.core.mixes_drawn().unwrap()[0].iter().map(|s| s.id.clone()).collect::<Vec<_>>();
        wire.route("getRandomSongs", r#"{"subsonic-response":{"status":"ok","randomSongs":{"song":[{"id":"x","title":"x","isDir":false}]}}}"#);
        synced(&c);
        yesterday(&c);
        *wire.offline.lock() = true;
        assert!(!block(c.mix_ensure(MIXES[0].id.into(), false)) && !block(c.mix_warm_all()) && !c.home_mixes_due());
        c.home_mixes_kept().unwrap();
        assert_eq!(shown(), ["a"]);

        switch(&c, false);
        assert!(c.home_mixes_due(), "off, a new day draws new mixes as before");
        switch(&c, true);
        *wire.offline.lock() = false;
        let change = block(c.kept_mixes_sync()).unwrap();
        assert!(change.drawn);
        assert_eq!((shown(), change.change.queued.fresh, change.change.gone), (vec!["x".to_string()], own(&["x"]), own(&["a"])));
    }

    #[test]
    fn provider_songs_are_never_fetched() {
        let (c, _) = keeping(&["a", "ext-deezer-song-1"]);
        assert_eq!(sync(&c).queued.fresh, own(&["a"]));
    }

    #[test]
    fn a_groups_mixes_are_kept_in_each_members_rows() {
        let (_dir, group, _, _) = crate::sources::tests::saved_group();
        let of = |member: &str, id: &str| Song { source: Some(member.into()), ..song(id) };
        MIXES.iter().enumerate().for_each(|(at, _)| draw(&group, at, Vec::new()));
        draw(&group, 0, vec![of("a", "x"), of("b", "x"), of("b", "y")]);
        switch(&group, true);
        let (mut fresh, gone) = synced(&group);
        fresh.sort();
        let key = |member: &str, id: &str| of(member, id).key();
        assert_eq!((fresh, gone), (vec![key("a", "x"), key("b", "x"), key("b", "y")], vec![]));
        draw(&group, 0, vec![of("b", "x")]);
        assert_eq!(synced(&group), (vec![], vec![key("a", "x"), key("b", "y")]));
        switch(&group, false);
        assert_eq!(synced(&group), (vec![], vec![key("b", "x")]));
    }
}
