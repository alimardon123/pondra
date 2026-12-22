//! Signing in (redesign step 7, piece 2): what every door does with a credential, in one place. A door reads its wire's
//! credential (`auth::Credential`: an `Authorization` header, Kafka's SASL PLAIN, Postgres's password message) and asks an
//! `Attempt`, which owns what each door did by copy before:
//! - the lock: past ten failures a minute for an address and a name, that pair is refused at once, the right password
//!   too (`auth::guessing`);
//! - whom it signs in (`users::who_or_why`; a token as the password signs in the token's principal, whatever the name);
//! - a refused password counted against that address and name (a token sent as the password is no guess at one, as it is
//!   never checked as one: not counted, invariant 381);
//! - 400 ms before every refusal, so a guess costs time at every door alike;
//! - the audit line, and the words: the same sentence at every door, each door adding only its own code (`Kind`); a
//!   token signed in under another name than its principal's is audited naming both (`audit::signed_as`).
//!
//! A door keeps only its own: its wire's codes, whether a password may cross a plain connection (`tls`), and what
//! a credential that signs nobody in is where one isn't needed (an open node's caller, the shell's own). SCRAM's two
//! messages are here too (`scram_first`, `scram_last`, piece 3), and OAUTHBEARER's token under a name (`bearer`, piece 4:
//! Postgres's; Kafka's comes with no name, a `Credential::Token`), and a sign-in an identity provider's flow refused
//! (`provider_refused`). A door keeps only its wire: OAUTHBEARER's error round, the browser's redirect. A connection or
//! stream that outlives a change of who may do what signs in again here too (`again`, piece 5), with what it signed in with.
use crate::app::App;
/// May a request read or write the tables of another database attached here: refused when that one signs in on its own
/// (`users::across`). Every door that reaches an attached lake asks it here.
pub use crate::users::across;
/// Is a sign-in's password a token (`users::is_token`: a token's name, or a token's form)? What a door asks before it
/// lets a password cross where only a token may (Flight's sign-in), as `Attempt::plain` asks it of one that signed in.
#[cfg(feature = "doors")]
pub use crate::users::is_token;
/// A session for a user who signed in (`users::session`: `ps_…`, and when it ends: `POST /login`'s), and the one a door
/// hands back to whom its sign-in signed in, to sign in with from then on (`users::session_for`: Flight's handshake). One
/// an identity provider's token signed in gets a session naming the provider (ADR-074 §5), the token not checked again.
#[cfg(feature = "doors")]
pub use crate::users::{session, session_for};
/// Has the lake been served with tokens (`users::signed`)? A node with none of its own then refuses a request that signs
/// nothing in, saying so (HTTP's guard).
#[cfg(feature = "doors")]
pub use crate::users::signed;
/// Does an identity provider sign users in here (`users::provided`; Err: its providers can't be read)? What MCP's 401 asks
/// before it says where they are (HTTP's `challenge`, RFC 9728).
#[cfg(feature = "doors")]
pub use crate::users::provided;
/// The principal a user signs in as (`users::principal`), as SCRAM's last message signs one in: what a change a node sends
/// its leader for that user runs as (HTTP's `auth::AS_USER`).
#[cfg(feature = "doors")]
pub use crate::users::principal;

/// Does the lake's key for its nodes (`pn_`) sign a request in at a node with no admin token (`users::nodes_key`): always
/// with a master key every node shares (`ext::shared_master`), which seals the lake's keys; else only from this machine or
/// with a certificate the nodes' authority signed (`vouched`)? A door that takes the key refuses it otherwise, saying why
/// (HTTP's guard).
#[cfg(feature = "doors")]
pub fn nodes_key_taken(vouched: bool) -> bool { crate::users::nodes_key(false, crate::ext::shared_master(), vouched) }
use crate::auth::{Credential, Principal};

/// What a refusal costs, at every door.
pub const PAUSE: std::time::Duration = std::time::Duration::from_millis(400);

/// What a wrong name or password is told, at every door.
pub const WRONG_PASSWORD: &str = "wrong user name or password";

/// What a password refused where one may not cross is (`Attempt::plain`); each door tells it with its way out.
pub const PLAIN: &str = "a password crosses only TLS from another machine";

/// What a token that signs nobody in is told (an identity provider's says why instead: `users::who_or_why`).
pub const WRONG_TOKEN: &str = "wrong token";

/// What a credential held to sign in again is told once it signs in no more (`again`), at every door.
pub const SIGNED_OUT: &str = "it can't sign in any more (dropped, NOLOGIN, its password changed, or its token revoked or ended)";

/// Whom the credential a connection or stream signed in with signs in now, once its principal is stale (`Principal::again`,
/// which audits a refusal as "sign in again"), at every door (piece 5). Not counted, paused or audited here: a credential
/// that signed in once is no guess. Why not: an identity provider's words, else `SIGNED_OUT`.
pub async fn again(app: &App, credential: &Credential) -> Result<Principal, String> {
    match crate::users::who_or_why(&app.lake, &app.auth, credential, false).await {
        Ok(p) => Ok(placed(app, p).await),
        Err(why) => Err(why.unwrap_or_else(|| SIGNED_OUT.into())),
    }
}

/// Is `password`, which `user` signed in with, a user's own token (`pt_`) or a session (`ps_`)? One in such a form signs in
/// again here (`users::who_and_how`: not counted, paused or audited), and None says it signs nobody in now; one that is the
/// user's password (set before #864) is no token. A door that hands back a token to sign in with (Flight's handshake)
/// hands such a one back as itself, which every call checks again: a session made from a token would outlive a DROP TOKEN
/// and the token's own end (11-06 audit H2); one made from a session, its session's end and its identity provider's DROP
/// (12-21 audit M2).
#[cfg(feature = "doors")]
pub async fn own_token(app: &App, user: &str, password: &str) -> Option<bool> {
    if !password.starts_with("pt_") && !password.starts_with("ps_") {
        return Some(false);
    }
    let credential = Credential::Password { user: user.into(), password: password.into() };
    crate::users::who_and_how(&app.lake, &app.auth, &credential, false).await.ok().map(|(_, by)| by == crate::users::By::Token)
}

/// Signed in: a principal under WRITES TO BRANCH has its branch here before its first statement (`agent::ready`, step 6
/// piece 6d), at every door, and its session signs in again (`Principal::until`, `stale`) when its branch is due to be kept
/// for its EXPIRING again, so a session in use keeps it (12-05 audit M2). One that can't be made is said on the node's log,
/// and the principal signs in still: what its statements name is refused naming its branch (`path::home`), never read here.
pub async fn placed(app: &App, mut p: Principal) -> Principal {
    if p.scope.branch().is_some() {
        let expiring = p.scope.limits().and_then(|l| l.branch_expiring);
        match crate::agent::ready(app, &p.name, expiring).await {
            Ok(again) => p.until = p.until.into_iter().chain(again).min(),
            Err(e) => eprintln!("{}'s branch (WRITES TO BRANCH) isn't ready: {e:#}", p.name),
        }
    }
    p
}

/// One sign-in at a door: from where, and what it is audited as.
pub struct Attempt<'a> {
    pub app: &'a App,
    pub door: &'static str,                 // (the audit's: "http", "postgres", "flight", "kafka")
    pub from: Option<std::net::SocketAddr>, // the connection's
    pub client: Option<std::net::IpAddr>,   // the one counted: behind a proxy, the client it names (`tls::Peer::client`)
    pub what: String,                       // (the audit's: "sign in", or HTTP's request)
    pub vouched: bool,                      // (from this machine, or with the nodes' authority's certificate: `users::nodes_key`)
    pub plain: bool,                        // (a password may not cross its connection: `net::Listening::may_send_password`. A token may)
}

/// Why a sign-in was refused, which each door says in its own codes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    /// A name and a password that sign nobody in (Postgres's 28P01).
    Password,
    /// A token that signs nobody in, or an identity provider's token, which says why.
    Token,
    /// Its address and name past ten failures a minute: wait this many seconds (`auth::guessing`).
    Locked(u64),
    /// A credential that can't be read (`Credential::Malformed`).
    Malformed,
    /// A user's own password where a password may not cross (`Attempt::plain`): a plain connection from another machine.
    Plain,
}

/// A refused sign-in: its kind and what the client is told.
#[derive(Debug, Clone)]
pub struct Refusal {
    pub kind: Kind,
    pub words: String,
}

/// What a credential came to.
pub enum Tried {
    Signed(Principal),
    /// Nobody: none sent, or one that signs no one in, and why when a token says (`users::who_or_why`). Where a sign-in
    /// is needed the door ends it with `Attempt::refuse`.
    Nobody(Option<String>),
    Refused(Refusal),
}

impl Attempt<'_> {
    /// An attempt counted by the connection's own address (the doors whose wire names no client behind a proxy).
    pub fn at<'a>(app: &'a App, door: &'static str, from: Option<std::net::SocketAddr>) -> Attempt<'a> {
        Attempt { app, door, from, client: from.map(|a| a.ip()), what: "sign in".into(), vouched: false, plain: false }
    }

    /// Whom `credential` signs in: refused at once when it can't be read, or when its name is locked out from this
    /// address; `Nobody` when it signs no one in (not yet counted: `refuse`).
    pub async fn check(&self, credential: &Credential) -> Tried {
        if let Some(why) = credential.malformed() {
            return Tried::Refused(self.refused(Kind::Malformed, "", why).await);
        }
        if let Some(user) = credential.user() {
            if let Some(wait) = crate::auth::guessing(&self.app.lake, self.client, user) {
                return Tried::Refused(self.refused(Kind::Locked(wait), user, crate::auth::guessing_says(user, wait)).await);
            }
        }
        match crate::users::who_and_how(&self.app.lake, &self.app.auth, credential, self.vouched).await {
            Ok((_, crate::users::By::Password)) if self.plain => {
                // (a value in a token's form can be a password set before #864: what signed it in decides, not its form. Not
                // a guess: no pause)
                let user = credential.user().unwrap_or_default();
                crate::audit::refused_by(self.app, user, self.door, self.from, self.client, &self.what, PLAIN).await;
                Tried::Refused(Refusal { kind: Kind::Plain, words: PLAIN.into() }) // (each door says it its own way: `net::PASSWORD_PLAIN`)
            }
            Ok((p, _)) => {
                // (a token under another name signs in its own principal: the audit names both)
                if let Some(given) = credential.user() {
                    crate::audit::signed_as(self.app, &p.name, given, self.door, self.from, self.client);
                }
                Tried::Signed(placed(self.app, p).await)
            }
            Err(why) => Tried::Nobody(why),
        }
    }

    /// `check`, where a sign-in is needed: a credential that signs nobody in is refused (`refuse`).
    pub async fn sign_in(&self, credential: &Credential) -> Result<Principal, Refusal> {
        match self.check(credential).await {
            Tried::Signed(p) => Ok(p),
            Tried::Refused(r) => Err(r),
            Tried::Nobody(why) => Err(self.refuse(credential, why).await),
        }
    }

    /// A user's own password (`POST /login`'s: no token, which a session isn't made from), checked as `check` checks one.
    pub async fn password(&self, user: &str, password: &str) -> Result<(), Refusal> {
        let credential = Credential::Password { user: user.into(), password: password.into() };
        if let Some(wait) = crate::auth::guessing(&self.app.lake, self.client, user) {
            return Err(self.refused(Kind::Locked(wait), user, crate::auth::guessing_says(user, wait)).await);
        }
        match crate::users::password_ok(&self.app.lake, user, password).await {
            true => Ok(()),
            false => Err(self.refuse(&credential, None).await),
        }
    }

    /// SCRAM's first message (Postgres): refused at once when its name is locked out from this address, as `check` is;
    /// else the exchange begun and SCRAM's answer, under the name's verifier: a built-in name's token, a user's password,
    /// or, for a name with neither, one no password fits, so it is told what a wrong password is, at the end, and no sooner.
    pub async fn scram_first(&self, user: &str, first: &str) -> Result<(crate::users::Scram, String), Refusal> {
        if let Some(wait) = crate::auth::guessing(&self.app.lake, self.client, user) {
            return Err(self.refused(Kind::Locked(wait), user, crate::auth::guessing_says(user, wait)).await);
        }
        let verifier = match crate::users::BUILT_IN.contains(&user) {
            true => self.app.auth.token_for(user).filter(|t| !t.is_empty()).map(|t| crate::users::Verifier::of(&t)),
            false => crate::users::verifier(&self.app.lake, user).await,
        };
        let verifier = verifier.unwrap_or_else(|| crate::users::Verifier::of(&uuid::Uuid::new_v4().to_string()));
        match crate::users::Scram::first(verifier, first) {
            Ok(begun) => Ok(begun),
            Err(_) => Err(self.refused(Kind::Password, user, WRONG_PASSWORD.into()).await), // (a message that can't be read)
        }
    }

    /// SCRAM's last message: whom it signs in, and SCRAM's final answer; a wrong proof is a wrong password, counted as
    /// `refuse` counts one, except a built-in name's, whose password is its token, random and never guessed.
    pub async fn scram_last(&self, begun: crate::users::Scram, user: &str, last: &str) -> Result<(Principal, String), Refusal> {
        let built_in = crate::users::BUILT_IN.contains(&user);
        let Ok(reply) = begun.last(last) else {
            if !built_in {
                crate::auth::guessed(&self.app.lake, self.client, user);
            }
            return Err(self.refused(Kind::Password, user, WRONG_PASSWORD.into()).await);
        };
        let who = match built_in {
            true => Some(Principal::token(self.app.auth.role_of_user(user))),
            false => crate::users::principal(&self.app.lake, user).await.ok(),
        };
        match who {
            Some(p) => Ok((placed(self.app, p).await, reply)),
            None => Err(self.refused(Kind::Password, user, WRONG_PASSWORD.into()).await),
        }
    }

    /// OAUTHBEARER's token, sent under `user` (Postgres's, as psql 18 sends an identity provider's): whom it signs in, as any
    /// token does, its own principal under any name (audited naming both). Refused, it says why (`sso`'s words for a
    /// provider's token), and it isn't counted: a provider's token isn't guessed, and counting it would lock the user out of
    /// the right one (invariant 381). It is never a password, though a value in a token's form may be one (`users::signed_in`).
    pub async fn bearer(&self, user: &str, token: &str) -> Result<Principal, Refusal> {
        match crate::users::who_or_why(&self.app.lake, &self.app.auth, &Credential::Token(token.into()), self.vouched).await {
            Ok(p) => {
                crate::audit::signed_as(self.app, &p.name, user, self.door, self.from, self.client);
                Ok(placed(self.app, p).await)
            }
            Err(why) => Err(self.refused(Kind::Token, user, why.unwrap_or_else(|| format!("the token doesn't sign in {user}"))).await),
        }
    }

    /// A sign-in an identity provider's flow refused (the browser's or the command line's last step, `sso_flow`): audited,
    /// then said after `PAUSE`, as every refusal is. `audited`: the audit's words where they say more than the client is told.
    pub async fn provider_refused(&self, audited: &str, words: String) -> Refusal {
        crate::audit::refused_by(self.app, "", self.door, self.from, self.client, &self.what, audited).await;
        tokio::time::sleep(PAUSE).await;
        Refusal { kind: Kind::Token, words }
    }

    /// One this attempt signed in (`user`, its name), refused what it asked (`why`, what it is told: HTTP's guard, a route
    /// that needs more rights than its role's, or one of the nodes' own): audited, as every refusal is. Not paused: a
    /// sign-in that worked is no guess. A door whose callers aren't the lake's users audits its sign-in's refusals here
    /// too, naming no user (`user` ""): Delta Sharing's recipients (`sharing.rs`, which pauses where a refusal answers
    /// a guess).
    #[cfg(feature = "doors")]
    pub async fn denied(&self, user: &str, why: &str) { crate::audit::refused_by(self.app, user, self.door, self.from, self.client, &self.what, why).await }

    /// A credential that signed nobody in, refused: counted against its name from this address when it was checked as the
    /// name's password: any password, and a token's form too for a user who has one (`users::sign_in` tries it as theirs,
    /// 11-22 audit L1). A token in a token-only user's place guesses at nothing, so it isn't counted (invariant 381). Then
    /// audited, and said: `why` when a token said it (`Tried::Nobody`).
    pub async fn refuse(&self, credential: &Credential, why: Option<String>) -> Refusal {
        if let Credential::Password { user, password } = credential {
            let checked = !crate::users::token_form(&self.app.auth, password)
                || (!crate::users::BUILT_IN.contains(&user.as_str()) && crate::users::verifier(&self.app.lake, user).await.is_some());
            if checked {
                crate::auth::guessed(&self.app.lake, self.client, user);
            }
        }
        let (kind, words) = match (why, credential) {
            (Some(why), _) => (Kind::Token, why),
            (None, Credential::Password { .. }) => (Kind::Password, WRONG_PASSWORD.into()),
            (None, _) => (Kind::Token, WRONG_TOKEN.into()),
        };
        self.refused(kind, credential.user().unwrap_or_default(), words).await
    }

    /// Audited, then said after `PAUSE`, as every refusal is.
    async fn refused(&self, kind: Kind, user: &str, words: String) -> Refusal {
        crate::audit::refused_by(self.app, user, self.door, self.from, self.client, &self.what, &words).await;
        tokio::time::sleep(PAUSE).await;
        Refusal { kind, words }
    }
}
