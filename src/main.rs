use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

pub struct Quire<K, V> {
    inner: Arc<Mutex<HashMap<K, Arc<Entry<V>>>>>,
}

struct Entry<V> {
    state: Mutex<EntryState<V>>,
    ready: Condvar,
}

struct EntryState<V> {
    result: Option<V>,
}

pub enum Role<K, V> {
    Leader(Leader<K, V>),
    Follower(Follower<V>),
}

pub struct Leader<K, V> {
    key: K,
    entry: Arc<Entry<V>>,
    inner: Arc<Mutex<HashMap<K, Arc<Entry<V>>>>>,
}

pub struct Follower<V> {
    entry: Arc<Entry<V>>,
}

impl<K, V> Quire<K, V>
where
    K: Eq + Hash + Clone,
{
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn enter(&self, key: K) -> Role<K, V> {
        let mut map = self.inner.lock().unwrap();

        if let Some(entry) = map.get(&key) {
            return Role::Follower(Follower {
                entry: Arc::clone(entry),
            });
        }

        let entry = Arc::new(Entry {
            state: Mutex::new(EntryState { result: None }),
            ready: Condvar::new(),
        });

        map.insert(key.clone(), Arc::clone(&entry));

        Role::Leader(Leader {
            key,
            entry,
            inner: Arc::clone(&self.inner),
        })
    }

    pub fn in_flight_len(&self) -> usize {
        self.inner.lock().unwrap().len()
    }
}

impl<K, V> Default for Quire<K, V>
where
    K: Eq + Hash + Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> Leader<K, V>
where
    K: Eq + Hash,
    V: Clone,
{
    pub fn publish(self, value: V) {
        {
            let mut state = self.entry.state.lock().unwrap();
            state.result = Some(value);
            self.entry.ready.notify_all();
        }

        let mut map = self.inner.lock().unwrap();
        map.remove(&self.key);
    }
}

impl<V> Follower<V>
where
    V: Clone,
{
    pub fn wait(self) -> V {
        let mut state = self.entry.state.lock().unwrap();

        loop {
            if let Some(value) = &state.result {
                return value.clone();
            }

            state = self.entry.ready.wait(state).unwrap();
        }
    }
}

fn main() {
    let quire = Arc::new(Quire::<String, String>::new());
    let mut handles = Vec::new();

    for i in 0..8 {
        let quire = Arc::clone(&quire);

        handles.push(thread::spawn(move || {
            match quire.enter("user:42".to_string()) {
                Role::Leader(leader) => {
                    println!("thread {i}: leader");
                    thread::sleep(Duration::from_millis(100));
                    leader.publish("loaded user 42".to_string());
                    "loaded user 42".to_string()
                }
                Role::Follower(follower) => {
                    println!("thread {i}: follower");
                    follower.wait()
                }
            }
        }));
    }

    for handle in handles {
        let value = handle.join().unwrap();
        assert_eq!(value, "loaded user 42");
    }

    assert_eq!(quire.in_flight_len(), 0);

    match quire.enter("user:42".to_string()) {
        Role::Leader(leader) => {
            leader.publish("loaded again".to_string());
        }
        Role::Follower(_) => unreachable!(),
    }

    println!("done");
}
