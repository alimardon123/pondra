//! What this machine signs its requests to a cloud with where no secret says it (ADR-171): the keys of its environment, or
//! the role its cloud lends it. A machine with neither reads a bucket as anybody does, unsigned, so a public one answers and
//! any other refuses at once: object_store on its own asks for a role that isn't there for 17 seconds, then fails. And a bucket
//! whose region nobody said is asked for it.
use crate::clock::Instant;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey as Aws};
use object_store::azure::{AzureConfigKey as Azure, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey as Google};
use object_store::{ClientOptions, RetryConfig};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

/// How long a machine's cloud is given to be reached, each of the two times it is asked, and to answer (it does both in a
/// millisecond or two), and how old "it lends no role" gets before it is asked again, beside the reads: a machine's role may
/// come after its programs start.
const REACHED: Duration = Duration::from_millis(500);
const ANSWERS: Duration = Duration::from_secs(1);
const AGAIN: Duration = Duration::from_secs(60);

/// Each name of `env` that begins with `prefix` and that object_store's builders know, with its value.
fn said<K: std::str::FromStr>(env: &[(OsString, OsString)], prefix: &str) -> Vec<(K, String)> {
    let read = |(k, v): &(OsString, OsString)| Some((k.to_str().filter(|k| k.starts_with(prefix))?.to_ascii_lowercase().parse().ok()?, v.to_str()?.to_string()));
    env.iter().filter_map(read).collect()
}

/// A builder of an S3 store with what the environment says: object_store's own `from_env`, which reads the process's while a host may
/// be changing it (`env::take`), over what the node knows of it. So `google` and `azure`.
pub(crate) fn amazon() -> AmazonS3Builder { said(&crate::env::vars(), "AWS_").into_iter().fold(AmazonS3Builder::new(), |b, (k, v)| b.with_config(k, v)) }

pub(crate) fn google() -> GoogleCloudStorageBuilder {
    let b = GoogleCloudStorageBuilder::new();
    let b = match crate::env::var("SERVICE_ACCOUNT") { Some(path) => b.with_service_account_path(path), None => b };
    said(&crate::env::vars(), "GOOGLE_").into_iter().fold(b, |b, (k, v)| b.with_config(k, v))
}

pub(crate) fn azure() -> MicrosoftAzureBuilder {
    let b = said(&crate::env::vars(), "AZURE_").into_iter().fold(MicrosoftAzureBuilder::new(), |b, (k, v)| b.with_config(k, v));
    match crate::env::var("IDENTITY_ENDPOINT") { Some(at) => b.with_msi_endpoint(at), None => b }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Cloud {
    Amazon,
    Google,
    Azure,
}

impl Cloud {
    fn of(scheme: &str) -> Option<Cloud> {
        match scheme {
            "s3" | "r2" => Some(Cloud::Amazon), // (R2 is asked as S3 is, with the same environment's keys)
            "gs" | "gcs" => Some(Cloud::Google),
            "az" | "azure" | "abfs" | "abfss" => Some(Cloud::Azure),
            _ => None,
        }
    }
}

/// What this process found out: whether a cloud's machine lends it a role, and when that was asked; whether it has no keys
/// for a cloud at all, as last looked; and the regions of buckets (None: it didn't say).
struct Found {
    lent: BTreeMap<Cloud, (Instant, bool)>,
    none: BTreeMap<Cloud, bool>,
    regions: BTreeMap<String, Option<String>>,
}

static FOUND: Mutex<Found> = Mutex::new(Found { lent: BTreeMap::new(), none: BTreeMap::new(), regions: BTreeMap::new() });

fn found<T>(f: impl FnOnce(&mut Found) -> T) -> T { f(&mut FOUND.lock().unwrap_or_else(PoisonError::into_inner)) }

/// Whether this machine has no keys for the cloud of `scheme`, as `look` last found.
pub(crate) fn none(scheme: &str) -> bool { Cloud::of(scheme).is_some_and(|c| found(|f| f.none.get(&c) == Some(&true))) }

/// The region bucket `name` of Amazon's said it is in, if `look` asked.
pub(crate) fn region(name: &str) -> Option<String> { found(|f| f.regions.get(name).cloned().flatten()) }

/// What a store made for a URL of `scheme` with no secret is made with: another when the environment changes (a notebook that
/// sets its keys after a first try), or when the machine is lent a role after it was asked.
pub(crate) fn made_with(scheme: Option<&str>) -> String {
    use std::hash::{Hash, Hasher};
    let Some(scheme) = scheme.filter(|s| cfg!(feature = "doors") && Cloud::of(s).is_some()) else { return "the node's own".into() };
    let env = crate::env::vars();
    let mut said: Vec<_> = env.iter().filter(|(k, _)| k.to_str().is_some_and(|k| ["AWS_", "GOOGLE_", "AZURE_"].iter().any(|p| k.starts_with(p)))).collect();
    said.sort_unstable();
    let mut h = std::hash::DefaultHasher::new();
    said.hash(&mut h);
    format!("the node's own {:x} {}", h.finish(), none(scheme))
}

/// Before a store is made for the bucket of `url`, with a secret's settings (`params`) or the machine's own keys: finds out
/// what `none` and `region` answer.
pub(crate) async fn look(url: &str, params: Option<&BTreeMap<String, String>>) {
    let Some(url) = url::Url::parse(url).ok().filter(|_| cfg!(feature = "doors")) else { return }; // (a page has no environment: `ext::has_keys`)
    let Some(cloud) = Cloud::of(url.scheme()) else { return };
    let own = params.is_none_or(crate::ext::lends_node);
    if own {
        let none = !named(cloud) && !match found(|f| f.lent.get(&cloud).copied()) {
            None => learn(cloud).await,
            Some((at, false)) if at.elapsed() > AGAIN => {
                drop(crate::spawns::untracked(async move { drop(learn(cloud).await) }));
                false
            }
            Some((_, lent)) => lent,
        };
        found(|f| f.none.insert(cloud, none));
    }
    let said = params.is_some_and(|p| p.contains_key("region") || p.contains_key("endpoint")) || own && {
        let env = amazon();
        [Aws::Region, Aws::Endpoint].iter().any(|k| env.get_config_value(k).is_some())
    };
    let Some(name) = url.host_str().filter(|_| url.scheme() == "s3" && !said) else { return };
    if found(|f| f.regions.contains_key(name)) {
        return;
    }
    let region = asked(name).await;
    found(|f| f.regions.insert(name.to_string(), region));
}

/// The region that bucket `name` of Amazon's says it is in.
#[cfg(feature = "doors")]
async fn asked(name: &str) -> Option<String> { object_store::aws::resolve_bucket_region(name, &ClientOptions::new().with_timeout(5 * ANSWERS)).await.ok() }
#[cfg(not(feature = "doors"))]
async fn asked(_: &str) -> Option<String> { None } // (a page looks for none: `look`)

/// `look`, for a lake at `dir`, reached as `reaches` say.
pub(crate) async fn look_at(dir: &str, reaches: &crate::reaches::Reaches) { look(dir, reaches.of(dir).as_ref().and_then(|r| r.params.as_ref())).await }

/// Whether the environment names keys for `cloud`. (Whether they work is its bucket's to say.)
fn named(cloud: Cloud) -> bool {
    macro_rules! any { ($env:expr, $($key:expr),+) => {{ let env = $env; [$($key),+].iter().any(|k| env.get_config_value(k).is_some_and(|v| v != "false")) }} }
    match cloud {
        Cloud::Amazon => any!(amazon(), Aws::AccessKeyId, Aws::WebIdentityTokenFile, Aws::ContainerCredentialsRelativeUri, Aws::ContainerCredentialsFullUri, Aws::SkipSignature),
        Cloud::Google => {
            // (`gcloud auth application-default login` leaves a file, which the builder reads)
            let (home, file) = if cfg!(windows) { ("APPDATA", "gcloud/application_default_credentials.json") } else { ("HOME", ".config/gcloud/application_default_credentials.json") };
            crate::env::var_os(home).is_some_and(|h| std::path::Path::new(&h).join(file).exists())
                || any!(google(), Google::ServiceAccount, Google::ServiceAccountKey, Google::ApplicationCredentials, Google::BearerToken, Google::SkipSignature)
        }
        Cloud::Azure => any!(azure(), Azure::AccessKey, Azure::SasKey, Azure::Token, Azure::ClientSecret, Azure::FederatedTokenFile, Azure::MsiEndpoint, Azure::UseAzureCli, Azure::UseEmulator, Azure::SkipSignature),
    }
}

/// Whether the machine's own service gives a role's keys for `cloud`, asked now. (A builder that fails counts as a yes: the
/// store made next says why.)
async fn learn(cloud: Cloud) -> bool {
    let options = ClientOptions::new().with_allow_http(true).with_connect_timeout(REACHED).with_timeout(ANSWERS);
    let retry = RetryConfig { max_retries: 1, retry_timeout: 3 * ANSWERS, ..Default::default() };
    macro_rules! gives { ($b:expr) => { match $b.with_client_options(options).with_retry(retry).build() { Ok(store) => store.credentials().get_credential().await.is_ok(), Err(_) => true } } }
    let lent = match cloud {
        Cloud::Amazon => gives!(amazon().with_bucket_name("any")),
        Cloud::Google => gives!(google().with_bucket_name("any")),
        Cloud::Azure => gives!(azure().with_account("any").with_container_name("any")),
    };
    found(|f| f.lent.insert(cloud, (Instant::now(), lent)));
    lent
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store's builder is told what the environment says of its cloud, as `from_env` tells it: names it knows, in capitals.
    #[test]
    fn a_store_is_made_with_what_the_environment_says_of_its_cloud() {
        let env: Vec<(OsString, OsString)> = [("AWS_ACCESS_KEY_ID", "k"), ("AWS_ENDPOINT_URL", "http://here"), ("AWS_PROFILE_OF_NOBODY", "x"), ("aws_region", "low"), ("GOOGLE_BUCKET", "b"), ("AZURE_STORAGE_ACCOUNT_NAME", "a")]
            .map(|(k, v)| (k.into(), v.into())).into();
        let mut amazon = said::<Aws>(&env, "AWS_");
        amazon.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(amazon, [(Aws::Endpoint, "http://here".to_string()), (Aws::AccessKeyId, "k".to_string())]);
        assert_eq!(said::<Google>(&env, "GOOGLE_"), [(Google::Bucket, "b".to_string())]);
        assert_eq!(said::<Azure>(&env, "AZURE_"), [(Azure::AccountName, "a".to_string())]);
    }
}
