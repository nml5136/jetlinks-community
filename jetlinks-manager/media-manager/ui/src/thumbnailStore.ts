export interface StoredThumbnail {
  blob: Blob
  capturedAt: number
}

// IndexedDB is scoped to the station origin. Never use a login token as a storage key.
type Key = [userId: string, deviceId: string, version: number]
const storeName = 'thumbnails'
let database: Promise<IDBDatabase> | undefined

function openDatabase() {
  return database ??= new Promise<IDBDatabase>((resolve, reject) => {
    const request = indexedDB.open('jetlinks.media', 1)
    request.onupgradeneeded = () => request.result.createObjectStore(storeName)
    request.onerror = () => reject(request.error)
    request.onblocked = () => reject(new Error('IndexedDB blocked'))
    request.onsuccess = () => {
      const db = request.result
      db.onversionchange = () => {
        db.close()
        database = undefined
      }
      resolve(db)
    }
  })
}

// Restricted browser storage and quota errors must not prevent a page-local preview.
async function run<T>(mode: IDBTransactionMode, action: (store: IDBObjectStore) => IDBRequest<T>) {
  try {
    const db = await openDatabase()
    return await new Promise<T>((resolve, reject) => {
      const tx = db.transaction(storeName, mode)
      const request = action(tx.objectStore(storeName))
      tx.oncomplete = () => resolve(request.result)
      tx.onabort = () => reject(tx.error)
    })
  } catch {
    return undefined
  }
}

export const thumbnailStore = {
  async get(key: Key): Promise<StoredThumbnail | undefined> {
    const image = await run<StoredThumbnail>('readonly', store => store.get(key))
    if (image?.blob instanceof Blob && image.blob.type === 'image/jpeg' && image.blob.size &&
        Number.isFinite(image.capturedAt)) return image
  },
  async put(key: Key, image: StoredThumbnail) {
    await run('readwrite', store => store.put(image, key))
  },
  async prune(userId: string, versions: Map<string, number>) {
    // Scan only this account's keys, without loading other pages' JPEGs.
    await run('readwrite', store => {
      const keys = store.getAllKeys(IDBKeyRange.bound([userId], [userId, []]))
      keys.onsuccess = () => {
        for (const key of keys.result) {
          const [, id, version] = key as Key
          const current = versions.get(id)
          if (current === undefined || version < current) store.delete(key)
        }
      }
      return keys
    })
  },
}
