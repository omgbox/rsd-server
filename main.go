package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	lru "github.com/hashicorp/golang-lru"
	"github.com/lotusdblabs/lotusdb/v2"
	"github.com/shirou/gopsutil/v4/process"
	"github.com/example/rsd95/admin"
	"github.com/example/rsd95/tasks"
)

const allUserAPIKeysMapDBKey = "all_user_api_keys_map"

type APIKeyData struct {
    ID        string    `json:"id"` // New field for unique ID
    Key       string    `json:"key"`
    CreatedAt time.Time `json:"createdAt"`
}





const AppVersion = "RSD 10 API Server"
const SubtitleFeatureVersion = "2.0"

// --- Structs for Caching ---
type cacheEntry struct {
	mu            sync.Mutex
	torrent       *torrent.Torrent
	prevBytesRead int64
	prevReadTime  time.Time
	lastAccessed  time.Time
}

// --- Structs for API JSON Responses ---
type FileInfo struct {
	Path          string `json:"path"`
	Size          int64  `json:"size"`
	SizeHuman     string `json:"size_human"`
	OriginalIndex int    `json:"originalIndex"`
}
type Metadata struct {
	Name           string     `json:"name"`
	InfoHash       string     `json:"infoHash"`
	TotalSize      int64      `json:"totalSize"`
	TotalSizeHuman string     `json:"totalSize_human"`
	FileCount      int        `json:"fileCount"`
	Files          []FileInfo `json:"files,omitempty"`
}
type FileStatus struct {
	Path                string  `json:"path"`
	Size                int64   `json:"size"`
	BytesCompleted      int64   `json:"bytesCompleted"`
	PercentageCompleted float64 `json:"percentageCompleted"`
}
type StatusInfo struct {
	InfoHash            string       `json:"infoHash"`
	Name                string       `json:"name"`
	TotalBytes          int64        `json:"totalBytes"`
	BytesCompleted      int64        `json:"bytesCompleted"`
	PercentageCompleted float64      `json:"percentageCompleted"`
	DownloadSpeedBps    float64      `json:"downloadSpeedBps"`
	DownloadSpeedHuman  string       `json:"downloadSpeedHuman"`
	ConnectedPeers      int          `json:"connectedPeers"`
	Files               []FileStatus `json:"files"`
	StreamingFileSize   int64        `json:"streamingFileSize,omitempty"`
	StreamingFileSizeHuman string    `json:"streamingFileSizeHuman,omitempty"`
	StreamingFileName   string    `json:"streamingFileName,omitempty"`
}

type AddMagnetResponse struct {
	Metadata      Metadata   `json:"metadata"`
	Files         []FileInfo `json:"files"`
}



// TorrentClient holds the main torrent client and cache.
type TorrentClient struct {
	client          *torrent.Client
	ctx             context.Context
	cache           *lru.Cache
	db              *lotusdb.DB
	restartChan     chan<- bool
	downloadDir     string
	port            int
	apiKey          string // API key for securing access
	baseURL         string // New field for the base URL for internal ffmpeg/ffprobe calls
	taskManager     *tasks.TaskManager

	globalFileCleanupExpireDuration time.Duration // New field for the expiration duration for periodic global file cleanup
	globalFileCleanupInterval       time.Duration // New field for the interval of periodic global file cleanup
}

// NewTorrentClient initializes the application.
func NewTorrentClient(ctx context.Context, downloadDir string, restartChan chan<- bool, port int, globalFileCleanupExpireDuration time.Duration, globalFileCleanupInterval time.Duration, baseURL string, startupAPIKey string) (*TorrentClient, error) {
	http.DefaultClient.Transport = &http.Transport{
		Proxy: http.ProxyFromEnvironment, DialContext: (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns: 100, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
	}
	cfg := torrent.NewDefaultClientConfig()
	cfg.ListenPort = 0 // Use a random open port
	cfg.Seed = false
	cfg.DataDir = downloadDir
	// --- Performance Tuning ---
	cfg.EstablishedConnsPerTorrent = 100 // Increase connection limit

	client, err := torrent.NewClient(cfg)
	if err != nil {
		return nil, err
	}

	// Resolve absolute path for downloadDir
	absDownloadDir, err := filepath.Abs(downloadDir)
	if err != nil {
		return nil, fmt.Errorf("failed to get absolute path for download directory: %w", err)
	}

	// --- LotusDB Initialization ---
	dbPath := filepath.Join(absDownloadDir, "lotusdb_meta")
	if err := os.MkdirAll(dbPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create lotusdb directory: %w", err)
	}
	opts := lotusdb.DefaultOptions
	opts.DirPath = dbPath
	var db *lotusdb.DB
	for i := 0; i < 5; i++ {
		db, err = lotusdb.Open(opts)
		if err == nil {
			break
		}
		log.Printf("Failed to open lotusdb, retrying... (%d/5): %v", i+1, err)
		if strings.Contains(err.Error(), "the database directory is used by another process") {
			lockFilePath := filepath.Join(opts.DirPath, "FLOCK")
			log.Printf("Database is locked. Attempting to remove lock file: %s", lockFilePath)
			if removeErr := os.Remove(lockFilePath); removeErr != nil {
				log.Printf("Failed to remove lock file: %v", removeErr)
			}
		}
		time.Sleep(1 * time.Second)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to open lotusdb after 5 retries: %w", err)
	}
	// --- End LotusDB Initialization ---

	// --- API Key Loading Logic ---
	// The master API key is loaded exclusively from the environment variable.
	envAPIKey := os.Getenv("RSD_API_KEY")
	if envAPIKey == "" {
		keyBytes := make([]byte, 4)
		if _, err := rand.Read(keyBytes); err != nil {
			log.Printf("Warning: Failed to generate random master API key: %v", err)
		} else {
			envAPIKey = hex.EncodeToString(keyBytes)
			log.Printf("Warning: No master API key configured via RSD_API_KEY.")
			log.Printf("Auto-generated master API key: %s", envAPIKey)
		}
	} else {
		log.Println("Master API key loaded from environment variable.")
		log.Println("Admin panel enabled.")
	}
	// --- End API Key Loading ---

	tc := &TorrentClient{
		client:          client,
		ctx:             ctx,
		db:              db,
		restartChan:     restartChan,
		downloadDir:     absDownloadDir,
		port:            port,
		apiKey:          envAPIKey, // This is the master key
		globalFileCleanupExpireDuration: globalFileCleanupExpireDuration,
		globalFileCleanupInterval:       globalFileCleanupInterval,
		baseURL:         baseURL,
		taskManager:     tasks.NewTaskManager(),
	}

	// --- LRU Cache Initialization ---
	lruCache, err := lru.NewWithEvict(2, func(key interface{}, value interface{}) {
		if entry, ok := value.(*cacheEntry); ok {
			log.Printf("Evicting torrent from LRU cache: %s", entry.torrent.Name())


			// Delete main torrent files
			log.Printf("Deleting files for evicted torrent: %s", entry.torrent.Name())
			torrentDir := filepath.Join(tc.downloadDir, entry.torrent.Name())
			if err := os.RemoveAll(torrentDir); err != nil {
				log.Printf("Error deleting torrent directory %s: %v", torrentDir, err)
			} else {
				log.Printf("Successfully deleted torrent directory %s", torrentDir)
			}

			// --- NEW: Delete associated .mkv.part file if it exists directly in downloadDir ---
			partFilePath := filepath.Join(tc.downloadDir, entry.torrent.Name()+".part")
			if _, err := os.Stat(partFilePath); err == nil {
				log.Printf("Deleting associated .mkv.part file: %s", partFilePath)
				if err := os.Remove(partFilePath); err != nil {
					log.Printf("Error deleting .mkv.part file %s: %v", partFilePath, err)
				} else {
					log.Printf("Successfully deleted .mkv.part file %s", partFilePath)
				}
			}
			// --- END NEW ---

			entry.torrent.Drop()
		}
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create LRU cache: %w", err)
	}
	tc.cache = lruCache
	// --- End LRU Cache Initialization ---

	return tc, nil
}



func sanitize(s string) string {
	// Replace a set of special characters with underscores.
	return strings.NewReplacer(
		"<", "_", ">", "_", ":", "_", "\"", "_", "/", "_", "\\", "_", "|", "_", "?", "_", "*", "_",
		"[", "_", "]", "_", "(", "_", ")", "_",
	).Replace(s)
}

// --- Middleware ---
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Get the origin from the request header
		origin := r.Header.Get("Origin")
		if origin != "" {
			w.Header().Set("Access-Control-Allow-Origin", origin)
		} else {
			// Fallback to * if no origin is provided (e.g., for same-origin requests or direct access)
			w.Header().Set("Access-Control-Allow-Origin", "*")
		}

		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Filename, X-Filesize, X-Content-Type, X-API-Key") // Added X- headers to allowed headers
		w.Header().Set("Access-Control-Expose-Headers", "X-Filename, X-Filesize, X-Content-Type")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin") // Add Referrer-Policy header

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// authMiddleware protects handlers with an API key.
func (tc *TorrentClient) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestKey := r.Header.Get("X-API-Key")
		if requestKey == "" {
			// If header is empty, check query parameter
			requestKey = r.URL.Query().Get("api_key")
		}

		// 1. Check for master API key from environment variable.
		// This key grants access to all endpoints.
		if tc.apiKey != "" && requestKey == tc.apiKey {
			next.ServeHTTP(w, r)
			return
		}

		// 2. Check for a user-specific API key in LotusDB.
		userAPIKeyDBKey := "user_apikey_" + requestKey
		apiKeyBytes, err := tc.db.Get([]byte(userAPIKeyDBKey))
		if err != nil {
			log.Printf("Unauthorized: API key not found in database.")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		var apiKeyData APIKeyData
		if err := json.Unmarshal(apiKeyBytes, &apiKeyData); err != nil {
			log.Printf("Unauthorized: Invalid API key format in database.")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		// 3. Compare key and check expiration (30 days).
		if requestKey != apiKeyData.Key {
			// This should ideally not happen if the DB key is derived from the requestKey.
			log.Printf("Unauthorized: Mismatched API key in database.")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		if time.Since(apiKeyData.CreatedAt) > 30*24*time.Hour {
			log.Printf("Unauthorized: API key has expired. Deleting it now.")
			if err := tc.db.Delete([]byte(userAPIKeyDBKey)); err != nil {
				log.Printf("CRITICAL: Failed to delete expired API key %s from database: %v", requestKey, err)
			} else {
				log.Printf("Successfully deleted expired API key %s.", requestKey)

				// Also remove from the master list of keys
				var allKeysMap map[string]APIKeyData
				mapBytes, err := tc.db.Get([]byte(allUserAPIKeysMapDBKey))
				if err == nil {
					if unmarshalErr := json.Unmarshal(mapBytes, &allKeysMap); unmarshalErr != nil {
						log.Printf("Error unmarshaling all user API keys map during expiry cleanup: %v", unmarshalErr)
					}
				}
				if allKeysMap != nil {
					delete(allKeysMap, apiKeyData.ID)
					updatedMapBytes, err := json.Marshal(allKeysMap)
					if err != nil {
						log.Printf("CRITICAL: Failed to marshal all user API keys map after deletion: %v", err)
					} else {
						if err := tc.db.Put([]byte(allUserAPIKeysMapDBKey), updatedMapBytes); err != nil {
							log.Printf("CRITICAL: Failed to save all user API keys map after deletion: %v", err)
						}
					}
				}
			}
			http.Error(w, "Unauthorized: API key expired", http.StatusUnauthorized)
			return
		}

		// If we reach here, the user key is valid.
		next.ServeHTTP(w, r)
	})
}



func (tc *TorrentClient) userAPIKeyStatusHandler(w http.ResponseWriter, r *http.Request) {
	requestKey := r.Header.Get("X-API-Key")

	// Handle the master key as a special case.
	if tc.apiKey != "" && requestKey == tc.apiKey {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"isMasterKey": true,
			"message":     "This is the master API key. It does not expire.",
		})
		return
	}

	// The authMiddleware has already validated the user key.
	// We fetch the data again to get the creation date.
	userAPIKeyDBKey := "user_apikey_" + requestKey
	apiKeyBytes, err := tc.db.Get([]byte(userAPIKeyDBKey))
	if err != nil {
		http.Error(w, "API key not found.", http.StatusNotFound)
		return
	}

	var apiKeyData APIKeyData
	if err := json.Unmarshal(apiKeyBytes, &apiKeyData); err != nil {
		http.Error(w, "Internal Server Error: Could not parse API key data.", http.StatusInternalServerError)
		return
	}

	expirationDate := apiKeyData.CreatedAt.Add(30 * 24 * time.Hour)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"isMasterKey": false,
		"createdAt":   apiKeyData.CreatedAt.Format(time.RFC3339),
		"expiresAt":   expirationDate.Format(time.RFC3339),
	})
}

// extensionVersionHandler returns the application and subtitle feature versions.
// Method: GET
// Description: Returns the current application version and subtitle feature version.
func (tc *TorrentClient) extensionVersionHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"appVersion":          AppVersion,
		"subtitleFeatureVersion": SubtitleFeatureVersion,
	})
}

// --- Helper Functions ---
func (tc *TorrentClient) getTorrentFromMagnet(magnetLink string) (*torrent.Torrent, error) {
	spec, err := metainfo.ParseMagnetURI(magnetLink)
	if err != nil {
		return nil, fmt.Errorf("invalid magnet link: %w", err)
	}
	spec.DisplayName = sanitize(spec.DisplayName)
	infoHash := spec.InfoHash.HexString()

	// 1. Check in-memory LRU cache
	if val, found := tc.cache.Get(infoHash); found {
		log.Printf("Using in-memory cached torrent for infohash: %s", infoHash)
		entry := val.(*cacheEntry)
		entry.mu.Lock()
		entry.lastAccessed = time.Now()
		entry.mu.Unlock()
		return entry.torrent, nil
	}

	// 2. Check LotusDB for persisted metadata
	if metaBytes, err := tc.db.Get([]byte(infoHash)); err == nil {
		log.Printf("Found metadata in LotusDB for infohash: %s", infoHash)
		mi, err := metainfo.Load(bytes.NewReader(metaBytes))
		if err != nil {
			log.Printf("Error loading metadata from LotusDB: %v. Falling back to magnet.", err)
		} else {
			t, err := tc.client.AddTorrent(mi)
			if err != nil {
				return nil, fmt.Errorf("failed to add torrent from cached metadata: %w", err)
			}
			select {
			case <-t.GotInfo():
			case <-tc.ctx.Done():
				t.Drop()
				return nil, tc.ctx.Err()
			case <-time.After(30 * time.Second):
				log.Printf("Timeout loading cached torrent info for infohash: %s", infoHash)
				t.Drop()
				return nil, errors.New("timeout loading cached torrent info")
			}
			log.Printf("Torrent info loaded from DB for: %s", t.Name())
			entry := &cacheEntry{torrent: t, prevReadTime: time.Now(), lastAccessed: time.Now()}
			tc.cache.Add(infoHash, entry)
			return t, nil
		}
	}

	// 3. Fetch from magnet link as a last resort
	log.Printf("Adding magnet link to client: %s", magnetLink)
	t, err := tc.client.AddMagnet(spec.String())
	if err != nil {
		return nil, fmt.Errorf("failed to add magnet link: %w", err)
	}

	log.Println("Waiting for torrent info...")
	select {
	case <-t.GotInfo():
		log.Printf("Torrent info received for: %s", t.Name())

		// Persist metadata to LotusDB
		var buf bytes.Buffer
		mi := t.Metainfo()
		if err := mi.Write(&buf); err != nil {
			log.Printf("Error writing metainfo to buffer for infohash %s: %v", infoHash, err)
		} else {
			if err := tc.db.Put([]byte(infoHash), buf.Bytes()); err != nil {
				log.Printf("Error saving metainfo to LotusDB for infohash %s: %v", infoHash, err)
			} else {
				log.Printf("Successfully saved metadata to LotusDB for infohash: %s", infoHash)
			}
		}
		entry := &cacheEntry{torrent: t, prevReadTime: time.Now(), lastAccessed: time.Now()}
		tc.cache.Add(infoHash, entry)
		return t, nil
	case <-tc.ctx.Done():
		return nil, tc.ctx.Err()
	case <-time.After(30 * time.Second):
		log.Printf("Timeout waiting for torrent info for infohash: %s", infoHash)
		t.Drop()
		return nil, errors.New("timeout getting torrent info")
	}
}

func humanReadableSize(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

func humanReadableSpeed(bytesPerSecond float64) string {
	return humanReadableSize(int64(bytesPerSecond)) + "/s"
}

func getFileToStream(t *torrent.Torrent, index int) *torrent.File {
	files := t.Files()
	if index >= 0 && index < len(files) {
		return files[index]
	}
	var largestFile *torrent.File
	var largestSize int64
	for _, file := range files {
		if file.Length() > largestSize {
			largestFile = file
			largestSize = file.Length()
		}
	}
	return largestFile
}

func getContentType(filename string) string {
	switch {
	case strings.HasSuffix(filename, ".mp4"):
		return "video/mp4"
	case strings.HasSuffix(filename, ".mkv"):
		return "video/x-matroska"
	default:
		return "application/octet-stream"
	}
}

// --- HTTP Handlers (DEFINED ONLY ONCE) ---

// ***************************************************************
// ***               START OF UPDATED FUNCTION                   ***
// ***************************************************************

func (tc *TorrentClient) streamHandler(w http.ResponseWriter, r *http.Request) {
	magnetLink := r.URL.Query().Get("url")
	if magnetLink == "" {
		http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
		return
	}

	t, err := tc.getTorrentFromMagnet(magnetLink)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if len(t.Files()) == 0 {
		http.Error(w, "No files in torrent", http.StatusNotFound)
		return
	}

	indexStr := r.URL.Query().Get("index")
	index, err := strconv.Atoi(indexStr)
	if err != nil {
		index = -1 // Will select the largest file by default
	}

	file := getFileToStream(t, index)
	if file == nil {
		http.Error(w, "Could not find a file in the torrent to stream", http.StatusInternalServerError)
		return
	}

	filename := filepath.Base(file.DisplayPath())
	fileSize := file.Length()
	contentType := getContentType(filename)

	log.Printf("Streaming file: %s (size: %d bytes)", filename, fileSize)

	// --- START of Manual Range Request Handling (from old code) ---
	w.Header().Set("Content-Disposition", fmt.Sprintf("inline; filename=\"%s\"; filename*=UTF-8''%s", filename, url.QueryEscape(filename)))
	w.Header().Set("X-Filename", filename)
	w.Header().Set("X-Filesize", strconv.FormatInt(fileSize, 10))
	w.Header().Set("X-Content-Type", contentType)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Type", contentType) // Moved here

	rangeHeader := r.Header.Get("Range")
	var start, end int64
	var contentLength int64

	if rangeHeader != "" {
		n, _ := fmt.Sscanf(rangeHeader, "bytes=%d-%d", &start, &end)
		if n < 1 {
			http.Error(w, "Invalid Range header", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if n == 1 {
			end = fileSize - 1
		}
		if start < 0 || start >= fileSize || end < start {
			http.Error(w, "Invalid byte range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if end >= fileSize {
			end = fileSize - 1
		}
		contentLength = end - start + 1

		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
		w.Header().Set("Content-Length", strconv.FormatInt(contentLength, 10)) // Moved here
		w.WriteHeader(http.StatusPartialContent) // Send 206 Partial Content status
	} else {
		// No range request, so stream the whole file
		start = 0
		end = fileSize - 1
		contentLength = fileSize
		w.Header().Set("Content-Length", strconv.FormatInt(contentLength, 10)) // Moved here
		w.WriteHeader(http.StatusOK) // Send 200 OK status
	}


	reader := file.NewReader()
	defer reader.Close()

	_, err = reader.Seek(start, io.SeekStart)
	if err != nil {
		log.Printf("Error seeking in file: %v", err)
		http.Error(w, "Error seeking in file", http.StatusInternalServerError)
		return
	}

	// Manual streaming loop with a buffer and flushing
	buf := make([]byte, 1024*512) // 512KB buffer
	bytesWritten := int64(0)
	for bytesWritten < contentLength {
		bytesToRead := contentLength - bytesWritten
		if int64(len(buf)) < bytesToRead {
			bytesToRead = int64(len(buf))
		}

		n, err := reader.Read(buf[:bytesToRead])
		if n > 0 {
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				log.Printf("Client disconnected during stream: %v", writeErr)
				return // Client probably closed the connection
			}
			// Check if w is an http.Flusher before calling Flush()
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush() // Force data to be sent
			}
			bytesWritten += int64(n)
		}
		if err != nil {
			if err != io.EOF {
				log.Printf("Error reading from torrent stream: %v", err)
			}
			break
		}
	}
	// --- END of Manual Range Request Handling ---
}

// ***************************************************************
// ***                 END OF UPDATED FUNCTION                   ***
// ***************************************************************






// subtitlesHandler extracts subtitles from a video file and serves them as WebVTT.
// Method: GET
// Query Parameters:
//   url (required): The magnet link of the torrent.
//   index (required): The 0-based index of the video file.
//   subIndex (optional): The 0-based index of the subtitle stream within the video file. Defaults to 0.
func (tc *TorrentClient) extractSubtitleHandler(w http.ResponseWriter, r *http.Request) {
	magnetLink := r.URL.Query().Get("url")
	if magnetLink == "" {
		http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
		return
	}
	fileIndexStr := r.URL.Query().Get("fileIndex") // Can be video or srt file index
	if fileIndexStr == "" {
		http.Error(w, "Missing 'fileIndex' query parameter", http.StatusBadRequest)
		return
	}
	fileIndex, err := strconv.Atoi(fileIndexStr)
	if err != nil {
		http.Error(w, "Invalid 'fileIndex' query parameter", http.StatusBadRequest)
		return
	}

	subIndexStr := r.URL.Query().Get("subIndex")
	subIndex := 0 // Default to the first subtitle track within a video
	if subIndexStr != "" {
		subIndex, err = strconv.Atoi(subIndexStr)
		if err != nil {
			http.Error(w, "Invalid 'subIndex' query parameter", http.StatusBadRequest)
			return
		}
	}

	isSRTFile := r.URL.Query().Get("isSRTFile") == "true"

		task := tc.taskManager.NewTask()

		requestKey := r.Header.Get("X-API-Key")

		go tc.runSubtitleExtraction(task, magnetLink, fileIndex, subIndex, isSRTFile, requestKey)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(task)
}

func (tc *TorrentClient) runSubtitleExtraction(task *tasks.ExtractionTask, magnetLink string, fileIndex int, subIndex int, isSRTFile bool, apiKey string) {
	// Get torrent and file info to determine file paths
	t, err := tc.getTorrentFromMagnet(magnetLink)
	if err != nil {
		task.SetError(err)
		return
	}
	if fileIndex < 0 || fileIndex >= len(t.Files()) {
		task.SetError(fmt.Errorf("File index out of bounds"))
		return
	}
	file := t.Files()[fileIndex]

	// Determine the on-disk path for the file
	var inputFilePath string
	if len(t.Files()) == 1 {
		inputFilePath = filepath.Join(tc.downloadDir, file.DisplayPath())
	} else {
		inputFilePath = filepath.Join(tc.downloadDir, t.Name(), file.DisplayPath())
	}

	// Construct the path for the VTT file
	vttFilePath := strings.TrimSuffix(inputFilePath, filepath.Ext(inputFilePath)) + ".vtt"

	// Check if the VTT file already exists (caching)
	if _, err := os.Stat(vttFilePath); err == nil {
		log.Printf("Serving cached VTT file: %s", vttFilePath)
		task.SetComplete(vttFilePath)
		return
	}

	log.Printf("Generating new VTT file for %s at %s", file.DisplayPath(), vttFilePath)

	var cmd *exec.Cmd
	headers := fmt.Sprintf("X-API-Key: %s\r\n", apiKey)

	if isSRTFile {
		// If it's an SRT file, directly convert it to VTT
		// Ensure the SRT file is downloaded first if it's not already
		log.Printf("Attempting to download SRT file: %s", inputFilePath)
		file.SetPriority(torrent.PiecePriorityNormal)
		reader := file.NewReader()
		defer reader.Close()
		// Read the entire file to ensure it's downloaded
		_, err := io.Copy(io.Discard, reader)
		if err != nil {
			task.SetError(fmt.Errorf("failed to download SRT file: %w", err))
			return
		}
		log.Printf("SRT file downloaded: %s", inputFilePath)

		cmd = exec.Command("ffmpeg",
			"-i", inputFilePath,
			"-f", "webvtt",
			vttFilePath,
		)
	} else {
		// Existing logic for extracting subtitles from a video stream
		streamURL := fmt.Sprintf(
			"%s/stream?url=%s&index=%d",
			tc.baseURL,
			url.QueryEscape(magnetLink),
			fileIndex,
		)

		// Get video duration using ffprobe for progress tracking
		probeCmd := exec.Command("ffprobe",
			"-v", "error",
			"-show_entries", "format=duration",
			"-of", "default=noprint_wrappers=1:nokey=1",
			"-headers", headers,
			streamURL,
		)
		durationOutput, err := probeCmd.Output()
		if err != nil {
			task.SetError(fmt.Errorf("failed to get video duration: %w", err))
			return
		}
		duration, err := strconv.ParseFloat(strings.TrimSpace(string(durationOutput)), 64)
		if err != nil {
			task.SetError(fmt.Errorf("failed to parse video duration: %w", err))
			return
		}

		// Create a temporary file for ffmpeg progress
		progressFile, err := os.CreateTemp("", "ffmpeg-progress-*")
		if err != nil {
			task.SetError(fmt.Errorf("failed to create progress file: %w", err))
			return
		}
		defer os.Remove(progressFile.Name())

		cmd = exec.Command("ffmpeg",
			"-progress", progressFile.Name(),
			"-headers", headers,
			"-i", streamURL,
			"-map", fmt.Sprintf("0:s:%d", subIndex),
			"-f", "webvtt",
			vttFilePath,
		)
		cmd.Stderr = os.Stderr // For debugging

		progressDone := make(chan struct{})
		go func() {
			for {
				select {
				case <-progressDone:
					return
				case <-tc.ctx.Done():
					return
				case <-time.After(1 * time.Second):
				}
				progressBytes, err := os.ReadFile(progressFile.Name())
				if err != nil {
					continue
				}
				progressStr := string(progressBytes)
				lines := strings.Split(progressStr, "\n")
				var outTime float64
				for _, line := range lines {
					if strings.HasPrefix(line, "out_time_ms=") {
						msStr := strings.TrimPrefix(line, "out_time_ms=")
						ms, err := strconv.ParseFloat(msStr, 64)
						if err == nil {
							outTime = ms / 1000000
						}
					}
				}
				if duration > 0 {
					progress := (outTime / duration) * 100
					task.UpdateProgress(progress)
				}
			}
		}()
		defer close(progressDone)
	}

	if err := cmd.Run(); err != nil {
		log.Printf("Error running ffmpeg to generate VTT file: %v", err)
		task.SetError(err)
		// Attempt to clean up potentially empty/corrupt VTT file
		os.Remove(vttFilePath)
		return
	}

	log.Printf("Successfully generated VTT file: %s", vttFilePath)
	task.SetComplete(vttFilePath)
}


func (tc *TorrentClient) subtitleDownloadHandler(w http.ResponseWriter, r *http.Request) {
	taskID := r.URL.Query().Get("id")
	if taskID == "" {
		http.Error(w, "Missing 'id' query parameter", http.StatusBadRequest)
		return
	}

	task, found := tc.taskManager.GetTask(taskID)
	if !found {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	if task.Status != "complete" {
		http.Error(w, "Task not complete", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "text/vtt")
	http.ServeFile(w, r, task.VTTPath)
}

func (tc *TorrentClient) subtitleStatusHandler(w http.ResponseWriter, r *http.Request) {
	taskID := r.URL.Query().Get("id")
	if taskID == "" {
		http.Error(w, "Missing 'id' query parameter", http.StatusBadRequest)
		return
	}

	task, found := tc.taskManager.GetTask(taskID)
	if !found {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(task)
}

// FFProbeFormat defines the structure for the format section of ffprobe output.
type FFProbeFormat struct {
	Duration string `json:"duration"`
}

// FFProbeStream defines the structure for a single stream from ffprobe output.
type FFProbeStream struct {
	CodecType string `json:"codec_type"`
}

// FFProbeOutput defines the structure for the overall ffprobe JSON output.
type FFProbeOutput struct {
	Format  FFProbeFormat   `json:"format"`
	Streams []FFProbeStream `json:"streams"`
}

// probeFileHandler uses ffprobe to check for subtitle streams in a file.
func (tc *TorrentClient) probeFileHandler(w http.ResponseWriter, r *http.Request) {
	magnetLink := r.URL.Query().Get("url")
	if magnetLink == "" {
		http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
		return
	}

	indexStr := r.URL.Query().Get("index")
	if indexStr == "" {
		http.Error(w, "Missing 'index' query parameter", http.StatusBadRequest)
		return
	}
	index, err := strconv.Atoi(indexStr)
	if err != nil {
		http.Error(w, "Invalid 'index' query parameter", http.StatusBadRequest)
		return
	}

	t, err := tc.getTorrentFromMagnet(magnetLink)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if index < 0 || index >= len(t.Files()) {
		http.Error(w, "File index out of bounds", http.StatusNotFound)
		return
	}

	// Construct the URL to the stream endpoint on our own server.
	// ffprobe will be fed this HTTP stream.
	streamURL := fmt.Sprintf(
		"%s/stream?url=%s&index=%s",
		tc.baseURL,
		url.QueryEscape(magnetLink),
		indexStr,
	)
	log.Printf("Probing file by feeding ffprobe with internal stream URL: %s", streamURL)

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	requestKey := r.Header.Get("X-API-Key")
	headers := fmt.Sprintf("X-API-Key: %s\r\n", requestKey)

	cmd := exec.CommandContext(ctx, "ffprobe",
		"-v", "quiet",
		"-print_format", "json",
		"-show_streams",
		"-headers", headers,
		streamURL, // Use the stream URL as input
	)

	output, err := cmd.Output()
	if err != nil {
		log.Printf("Error running ffprobe: %v", err)
		http.Error(w, "Failed to probe file", http.StatusInternalServerError)
		return
	}

	var probeResult FFProbeOutput
	if err := json.Unmarshal(output, &probeResult); err != nil {
		log.Printf("Error unmarshaling ffprobe output: %v", err)
		http.Error(w, "Failed to parse probe data", http.StatusInternalServerError)
		return
	}

	subtitleStreamCount := 0
	for _, stream := range probeResult.Streams {
		if stream.CodecType == "subtitle" {
			subtitleStreamCount++
		}
	}

	response := map[string]interface{}{
		"hasSubtitles":   subtitleStreamCount > 0,
		"subtitleTracks": subtitleStreamCount,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// rootHandler returns a simple message to confirm the server is running.
// Method: GET
// Description: Returns a static string with the application version.
func (tc *TorrentClient) rootHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "%s API Server", AppVersion)
}

// addMagnetHandler handles requests to add a torrent via a magnet link.
// Method: GET
// Query Parameters:
//   url (required): The magnet link of the torrent.
// Description: Adds the torrent to the client, retrieves its metadata, and returns details including file information.
func (tc *TorrentClient) addMagnetHandler(w http.ResponseWriter, r *http.Request) {
	magnetLink := r.URL.Query().Get("url")
	if magnetLink == "" {
		http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
		return
	}

	t, err := tc.getTorrentFromMagnet(magnetLink)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Prepare and filter file list
	var fileList []FileInfo
	for i, file := range t.Files() {
		fileList = append(fileList, FileInfo{Path: file.DisplayPath(), Size: file.Length(), SizeHuman: humanReadableSize(file.Length()), OriginalIndex: i})
	}

	// Respond with metadata and files
	var totalSize int64
	for _, file := range t.Files() {
		totalSize += file.Length()
	}
	metadata := Metadata{
		Name:           t.Name(),
		InfoHash:       t.InfoHash().HexString(),
		TotalSize:      totalSize,
		TotalSizeHuman: humanReadableSize(totalSize),
		FileCount:      len(t.Files()),
	}

	response := AddMagnetResponse{
		Metadata:      metadata,
		Files:         fileList,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}



type FetchTorrentURLRequest struct {
	URL string `json:"url"`
}

// fetchTorrentURLHandler fetches a .torrent file from a given URL and returns its magnet link.
// Method: POST
// Request Body: JSON object with a `url` field.
// Description: Downloads a .torrent file, parses it, and returns the corresponding magnet link.
func (tc *TorrentClient) fetchTorrentURLHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}

	var req FetchTorrentURLRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	log.Printf("Attempting to fetch URL: %s", req.URL)
	resp, err := http.Get(req.URL)
	if err != nil {
		log.Printf("Error fetching URL %s: %v", req.URL, err)
		http.Error(w, fmt.Sprintf("Failed to fetch URL: %v", err), http.StatusInternalServerError)
		return
	}
	defer resp.Body.Close()

	log.Printf("Fetched URL %s, Status: %s, Content-Type: %s", req.URL, resp.Status, resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK {
		log.Printf("Non-OK status code for URL %s: %s", req.URL, resp.Status)
		http.Error(w, fmt.Sprintf("Failed to fetch .torrent file from URL: %s", resp.Status), resp.StatusCode)
		return
	}

	torrentBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Printf("Error reading .torrent content from URL %s: %v", req.URL, err)
		http.Error(w, fmt.Sprintf("Failed to read .torrent content: %v", err), http.StatusInternalServerError)
		return
	}

	log.Printf("Successfully read %d bytes from URL: %s", len(torrentBytes), req.URL)
	mi, err := metainfo.Load(bytes.NewReader(torrentBytes))
	if err != nil {
		log.Printf("Error parsing .torrent file from URL %s: %v", req.URL, err)
		http.Error(w, fmt.Sprintf("Failed to parse .torrent file from URL: %v", err), http.StatusBadRequest)
		return
	}

	magnetLink := mi.Magnet(nil, nil).String()
	log.Printf("Successfully generated magnet link for URL %s: %s", req.URL, magnetLink);

	response := map[string]string{"magnetLink": magnetLink}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}





// filesHandler lists all files within a specified torrent.
// Method: GET
// Query Parameters:
//   url (required): The magnet link of the torrent.
// Description: Retrieves a list of files, their sizes, and human-readable sizes for a given torrent.
func (tc *TorrentClient) filesHandler(w http.ResponseWriter, r *http.Request) {
	magnetLink := r.URL.Query().Get("url")
	if magnetLink == "" {
		http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
		return
	}
	t, err := tc.getTorrentFromMagnet(magnetLink)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	var fileList []FileInfo
	for i, file := range t.Files() {
		fileList = append(fileList, FileInfo{Path: file.DisplayPath(), Size: file.Length(), SizeHuman: humanReadableSize(file.Length()), OriginalIndex: i})
	}
	response := struct {
		InfoHash string
		Files    []FileInfo
	}{InfoHash: t.InfoHash().HexString(), Files: fileList}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// metadataHandler retrieves metadata (name, info hash, total size, file count) for a torrent.
// Method: GET
// Query Parameters:
//   url (required): The magnet link of the torrent.
// Description: Returns basic information about the torrent, including its name, info hash, total size, and number of files.
func (tc *TorrentClient) metadataHandler(w http.ResponseWriter, r *http.Request) {
	magnetLink := r.URL.Query().Get("url")
	if magnetLink == "" {
		http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
		return
	}
	t, err := tc.getTorrentFromMagnet(magnetLink)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	var totalSize int64
	for _, file := range t.Files() {
		totalSize += file.Length()
	}
	metadata := Metadata{Name: t.Name(), InfoHash: t.InfoHash().HexString(), TotalSize: totalSize, TotalSizeHuman: humanReadableSize(totalSize), FileCount: len(t.Files())}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metadata)
}

// statusHandler provides detailed status information for a torrent.
// Method: GET
// Query Parameters:
//   url (required): The magnet link of the torrent.
//   index (optional): The index of a specific file to get streaming size/name for.
// Description: Returns current download progress, speed, connected peers, and individual file statuses.
func (tc *TorrentClient) statusHandler(w http.ResponseWriter, r *http.Request) {
	magnetLink := r.URL.Query().Get("url")
	if magnetLink == "" {
		http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
		return
	}

	t, err := tc.getTorrentFromMagnet(magnetLink)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	infoHashStr := t.InfoHash().HexString()
	val, found := tc.cache.Get(infoHashStr)
	if !found {
		http.Error(w, "Internal error: torrent not found in cache after loading", http.StatusInternalServerError)
		return
	}
	cachedEntry := val.(*cacheEntry)

	var streamingFileSize int64
	var streamingFileSizeHuman string
	var streamingFileName string

	indexStr := r.URL.Query().Get("index")
	log.Printf("statusHandler: Received indexStr: %s", indexStr)
	if indexStr != "" {
		index, parseErr := strconv.Atoi(indexStr)
		if parseErr == nil {
			log.Printf("statusHandler: Parsed index: %d", index)
			streamingFile := getFileToStream(t, index)
			log.Printf("statusHandler: getFileToStream returned: %v", streamingFile)
			if streamingFile != nil {
				streamingFileSize = streamingFile.Length()
				streamingFileSizeHuman = humanReadableSize(streamingFileSize)
				streamingFileName = filepath.Base(streamingFile.DisplayPath())
				log.Printf("statusHandler: Streaming file name: %s", streamingFileName)
			}
		}
	}

	var fileStatuses []FileStatus
	for _, file := range t.Files() {
		fileSize := file.Length()
		bytesCompleted := file.BytesCompleted()
		percentage := 0.0
		if fileSize > 0 {
			percentage = float64(bytesCompleted) / float64(fileSize) * 100
		}
		fileStatuses = append(fileStatuses, FileStatus{Path: file.DisplayPath(), Size: fileSize, BytesCompleted: bytesCompleted, PercentageCompleted: percentage})
	}
	totalBytes := t.Info().TotalLength()
	bytesCompleted := t.BytesCompleted()

	var downloadSpeed float64
	now := time.Now()

	cachedEntry.mu.Lock()
	timeDelta := now.Sub(cachedEntry.prevReadTime).Seconds()
	if timeDelta > 0.5 { // Only update speed every half second to avoid noisy data
		byteDelta := bytesCompleted - cachedEntry.prevBytesRead
		downloadSpeed = float64(byteDelta) / timeDelta

		cachedEntry.prevBytesRead = bytesCompleted
		cachedEntry.prevReadTime = now
	}
	cachedEntry.mu.Unlock()

	percentageCompleted := 0.0
	if totalBytes > 0 {
		percentageCompleted = float64(bytesCompleted) / float64(totalBytes) * 100
	}

	response := StatusInfo{
		InfoHash:            t.InfoHash().HexString(), Name: t.Name(), TotalBytes: totalBytes, BytesCompleted: bytesCompleted,
		PercentageCompleted: percentageCompleted, DownloadSpeedBps:    downloadSpeed,
		DownloadSpeedHuman:  humanReadableSpeed(downloadSpeed),
		ConnectedPeers:      t.Stats().ActivePeers, Files:               fileStatuses,
		StreamingFileSize:   streamingFileSize,
		StreamingFileSizeHuman: streamingFileSizeHuman,
		StreamingFileName:   streamingFileName,
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (tc *TorrentClient) Close() {
		tc.client.Close()
		if err := tc.db.Close(); err != nil {
			log.Printf("Error closing LotusDB: %v", err)
		}
}

// restartHandler triggers a graceful restart of the server.
// Method: GET
// Description: Sends a signal to the main loop to initiate a server restart.
func (tc *TorrentClient) restartHandler(w http.ResponseWriter, r *http.Request) {
	log.Println("Restart triggered via API.")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintln(w, "The server has been restarted.")
	// Non-blocking send in case no one is listening.
	select {
	case tc.restartChan <- true:
	default:
	}
}
// cleanupFilesHandler triggers a one-off cleanup of old files and directories.
// Method: GET
// Query Parameters:
//   expire (required): A duration string (e.g., '5m', '1h') specifying how old files must be to be deleted. Numeric values are assumed to be in minutes.
// Description: Deletes files and folders in the download directory older than the specified duration.
func (tc *TorrentClient) cleanupFilesHandler(w http.ResponseWriter, r *http.Request) {
	expireStr := r.URL.Query().Get("expire")
		if expireStr == "" {
			http.Error(w, "Missing 'expire' query parameter (e.g., '5m', '30')", http.StatusBadRequest)
			return
		}

		// If expireStr is purely numeric, assume it's in minutes
		if _, err := strconv.Atoi(expireStr); err == nil {
			expireStr += "m"
		}

		expireDuration, err := time.ParseDuration(expireStr)
		if err != nil {
			http.Error(w, fmt.Sprintf("Invalid 'expire' duration: %v", err), http.StatusBadRequest)
			return
		}

		log.Printf("Initiating global file deletion: expire=%s", expireStr)

		deletedCount, err := tc.performGlobalFileCleanup(expireDuration)
		if err != nil {
			log.Printf("Error during global file cleanup: %v", err)
			http.Error(w, fmt.Sprintf("Error during global file cleanup: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status":        "success",
			"deleted_items": deletedCount,
			"message":       fmt.Sprintf("Successfully deleted %d global files older than %s (%.0f minutes).", deletedCount, expireDuration, expireDuration.Minutes()),
		})
}

func (tc *TorrentClient) performGlobalFileCleanup(expireDuration time.Duration) (int, error) {
	thresholdTime := time.Now().Add(-expireDuration)
	deletedCount := 0

	// Collect all active torrent file paths for quick lookup
	activetorrentFilePaths := make(map[string]bool)

	for _, t := range tc.client.Torrents() {
		select {
		case <-t.GotInfo():
		case <-time.After(10 * time.Second):
			log.Printf("Skipping torrent %s: info not available after timeout", t.InfoHash().HexString())
			continue
		}
		for _, file := range t.Files() {
			// Construct the full path on disk, accounting for single-file torrents
			var fullPath string
			if len(t.Files()) == 1 {
				fullPath = filepath.Join(tc.downloadDir, file.DisplayPath())
			} else {
				fullPath = filepath.Join(tc.downloadDir, t.Name(), file.DisplayPath())
			}
			activetorrentFilePaths[fullPath] = true
		}
	}

	err := filepath.Walk(tc.downloadDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			log.Printf("Error accessing path %s: %v", path, err)
			return nil
		}

		// Skip the download directory itself
		if path == tc.downloadDir {
			return nil
		}

		// Skip lotusdb_meta directory
		if info.IsDir() && info.Name() == "lotusdb_meta" {
			return filepath.SkipDir
		}

		lowerPath := strings.ToLower(path)

		// Special handling for .mkv.part files
		if strings.HasSuffix(lowerPath, ".mkv.part") {
			// Derive the expected .mkv filename
			mkvPath := strings.TrimSuffix(path, ".part")

			// Check if the corresponding .mkv file is part of an active torrent
			if _, isActive := activetorrentFilePaths[mkvPath]; !isActive {
				// If the .mkv.part file is not associated with an active torrent
				// and it's older than the threshold, delete it.
				if info.ModTime().Before(thresholdTime) {
					log.Printf("Deleting orphaned .mkv.part file: %s", path)
					if err := os.Remove(path); err != nil {
						log.Printf("Failed to delete .mkv.part file %s: %v", path, err)
						return nil
					}
					deletedCount++
				}
			}
			return nil // Always handle .mkv.part files here and then skip further processing for them
		}



		// Skip files belonging to active torrents
		if _, isActive := activetorrentFilePaths[path]; isActive {
			return nil
		}

		// General cleanup for other files and folders
		if info.ModTime().Before(thresholdTime) {
			log.Printf("Deleting old item: %s (is dir: %t)", path, info.IsDir())
			if err := os.RemoveAll(path); err != nil {
				log.Printf("Failed to delete item %s: %v", path, err)
				return nil
			}
			deletedCount++
			if info.IsDir() {
				return filepath.SkipDir // Skip contents of deleted directory
			}
		}
		return nil
	})

	return deletedCount, err
}

// --- Automatic Cleanup of Inactive Torrents ---

func (tc *TorrentClient) cleanupInactiveTorrents(maxInactiveTime time.Duration) {
	log.Println("Running cleanup for inactive torrents...")
	keysToDrop := []string{}

	for _, key := range tc.cache.Keys() {
		if val, ok := tc.cache.Get(key); ok {
			entry := val.(*cacheEntry)
			entry.mu.Lock()
			inactiveDuration := time.Since(entry.lastAccessed)
			entry.mu.Unlock()

			if inactiveDuration > maxInactiveTime {
				infoHashStr, isString := key.(string)
				if !isString {
					continue
				}
				log.Printf("Torrent '%s' (hash: %s) inactive for %v, queueing for removal.", entry.torrent.Name(), infoHashStr, inactiveDuration)
				keysToDrop = append(keysToDrop, infoHashStr)
			}
		}
	}

	if len(keysToDrop) > 0 {
		log.Printf("Removing %d inactive torrent(s).", len(keysToDrop))
		for _, infoHash := range keysToDrop {
			if val, ok := tc.cache.Get(infoHash); ok {
				entry := val.(*cacheEntry)
				log.Printf("Dropping torrent '%s' (hash: %s).", entry.torrent.Name(), infoHash)
				entry.torrent.Drop()
				tc.cache.Remove(infoHash)
				if err := tc.db.Delete([]byte(infoHash)); err != nil {
					log.Printf("Failed to delete torrent metadata from LotusDB for hash %s: %v", infoHash, err)
				}
			}
		}
	} else {
		log.Println("No inactive torrents to clean up.")
	}
}

func (tc *TorrentClient) periodicCleanup(interval time.Duration, maxInactiveTime time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			tc.cleanupInactiveTorrents(maxInactiveTime)
		case <-tc.ctx.Done():
			log.Println("Stopping periodic cleanup.")
			return
		}
	}
}

func (tc *TorrentClient) startPeriodicGlobalFileCleanup() {
	if tc.globalFileCleanupInterval <= 0 || tc.globalFileCleanupExpireDuration <= 0 {
		log.Println("Periodic global file cleanup is disabled.")
		return
	}

	log.Printf("Starting periodic global file cleanup: interval=%v, expire=%v.", tc.globalFileCleanupInterval, tc.globalFileCleanupExpireDuration)
	ticker := time.NewTicker(tc.globalFileCleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			log.Printf("Running periodic global file cleanup for items older than %v.", tc.globalFileCleanupExpireDuration)
			deletedCount, err := tc.performGlobalFileCleanup(tc.globalFileCleanupExpireDuration)
			if err != nil {
				log.Printf("Error during periodic global file cleanup: %v", err)
			} else {
				log.Printf("Periodic global file cleanup completed: %d items deleted.", deletedCount)
			}
		case <-tc.ctx.Done():
			log.Println("Stopping periodic global file cleanup.")
			return
		}
	}
}

func killProcessOnPort(port int) {
	if runtime.GOOS == "windows" {
		return // /proc/net/tcp is not available on Windows
	}

	targetPortHex := fmt.Sprintf("%04X", port) // Convert port to hex for /proc/net/tcp
	tcpFiles := []string{"/proc/net/tcp", "/proc/net/tcp6"}
	inodeToPid := make(map[string]int)

	for _, tcpFile := range tcpFiles {
		content, err := os.ReadFile(tcpFile)
		if err != nil {
			// Log error but continue, as one file might not exist (e.g., tcp6 on IPv4-only system)
			log.Printf("Warning: Could not read %s: %v", tcpFile, err)
			continue
		}

		lines := strings.Split(string(content), "\n")
		for _, line := range lines[1:] { // Skip header line
			fields := strings.Fields(line)
			if len(fields) > 5 {
				localAddress := fields[1] // Format: "0100007F:0019" (IP:Port)
				state := fields[3]        // "0A" for LISTEN
				inode := fields[9]

				if state == "0A" && strings.HasSuffix(localAddress, ":"+targetPortHex) {
					// Found a listening socket on the target port
					inodeToPid[inode] = -1 // Placeholder, will find PID later
				}
			}
		}
	}

	if len(inodeToPid) == 0 {
		log.Printf("No process found listening on port %d via /proc/net/tcp(6)", port)
		return
	}

	// Iterate through /proc/<pid>/fd to find the PID associated with the inode
	pids, err := filepath.Glob("/proc/[0-9]*")
	if err != nil {
		log.Printf("Error globbing /proc for PIDs: %v", err)
		return
	}

	for _, pidDir := range pids {
		pidStr := filepath.Base(pidDir)
		pid, err := strconv.Atoi(pidStr)
		if err != nil {
			continue // Not a valid PID directory
		}

		fdDir := filepath.Join(pidDir, "fd")
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			continue // Cannot read fd directory (e.g., permission denied)
		}

		for _, fd := range fds {
			if fd.Type()&os.ModeSymlink != 0 {
				linkPath := filepath.Join(fdDir, fd.Name())
				target, err := os.Readlink(linkPath)
				if err != nil {
					continue
				}

				if strings.HasPrefix(target, "socket:[") && strings.HasSuffix(target, "]") {
					socketInode := target[strings.Index(target, "[")+1 : strings.Index(target, "]")]
					if _, found := inodeToPid[socketInode]; found {
						inodeToPid[socketInode] = pid // Found PID for this inode
					}
				}
			}
		}
	}

	// Now kill the identified processes
	killedCount := 0
	for inode, pid := range inodeToPid {
		if pid != -1 {
			proc, err := os.FindProcess(pid)
			if err != nil {
				log.Printf("Error finding process with PID %d (inode %s): %v", pid, inode, err)
				continue
			}

			log.Printf("Attempting to kill process with PID %d (inode %s) using port %d", pid, inode, port)
			if err := proc.Kill(); err != nil {
				log.Printf("Error killing process with PID %d (inode %s): %v", pid, inode, err)
			} else {
				log.Printf("Successfully killed process with PID %d (inode %s)", pid, inode)
				killedCount++
			}
		}
	}

	if killedCount == 0 {
		log.Printf("No active process found to kill on port %d", port)
	}
}

// --- Main Function ---
func main() {
	// Redirect log output to discard to prevent it from showing in CLI
	// log.SetOutput(io.Discard)

	var err error // Declare err here

	var defaultDownloadDir string
	usr, errUser := user.Current()
	if errUser != nil {
		log.Printf("Warning: Could not get current user home directory: %v. Falling back to current directory for downloads.", errUser)
		defaultDownloadDir = "."
	} else {
		defaultDownloadDir = filepath.Join(usr.HomeDir, "Downloads")
	}

	port := flag.Int("port", 3000, "Port to listen on for HTTP")
	tlsPort := flag.Int("tls-port", 0, "Port to listen on for HTTPS (0 to disable)")
	tlsCert := flag.String("tls-cert", "", "Path to TLS certificate file (required for HTTPS)")
	tlsKey := flag.String("tls-key", "", "Path to TLS key file (required for HTTPS)")
	downloadDir := flag.String("download-dir", defaultDownloadDir, "Directory to save downloaded files")
	cleanupInactiveAfter := flag.Duration("cleanup-inactive-after", 30*time.Minute, "Duration after which to clean up inactive torrents (e.g., '30m', '2h'). Set to '0' to disable.")
	cleanupFilesExpire := flag.Duration("cleanup-files-expire", 0, "Duration after which to delete old files and folders on startup (e.g., '5m', '1h'). Set to '0' to disable.")
	globalFileCleanupInterval := flag.Duration("global-file-cleanup-interval", 8*time.Minute, "Interval at which to periodically clean up old files and folders (e.g., '1h', '24h'). Set to '0' to disable.")
	globalFileCleanupExpire := flag.Duration("global-file-cleanup-expire", 5*time.Minute, "Duration after which to delete old files and folders during periodic cleanup (e.g., '5m', '1h'). Requires 'global-file-cleanup-interval' to be set. Set to '0' to disable.")
	baseURL := flag.String("base-url", "", "Base URL for internal ffmpeg/ffprobe calls (e.g., 'https://rsd.ovh'). If empty, defaults to http://localhost:port.")
	// Custom usage function to hide unwanted flags
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "--- My Custom Help ---\n")
		fmt.Fprintf(os.Stderr, "Usage of %s:\n\n\n", os.Args[0])
		// Define a list of flags to hide
		unwantedFlags := map[string]bool{
			"log_backtrace_at": true,
			"log_dir":          true,
			"log_link":         true,
			"logbuflevel":      true,
			"logtostderr":      true,
			"stderrthreshold":  true,
			"v":                true,
			"vmodule":          true,
			"alsologtostderr":  true,
		}
		flag.VisitAll(func(f *flag.Flag) {
			if _, ok := unwantedFlags[f.Name]; !ok {
				fmt.Fprintf(os.Stderr, "  --%s (default %v)\n\t%s\n\n", f.Name, f.DefValue, f.Usage)
			}
		})

		        // Add the example command at the end
		        fmt.Fprintf(os.Stderr, "\n\nExample:\n")
		        fmt.Fprintf(os.Stderr, "  ./rsd95 --global-file-cleanup-interval=1h --global-file-cleanup-expire=1m --base-url=https://rsd.ovh\n\n")
		        fmt.Fprintf(os.Stderr, "API Key Generation:\n")
		        fmt.Fprintf(os.Stderr, "  Master API Key: Set the RSD_API_KEY environment variable. Example: export RSD_API_KEY=$(head /dev/urandom | tr -dc A-Za-z0-9 | head -c 32)\n")
		        fmt.Fprintf(os.Stderr, "  User API Key: Generate via the /admin/generate-user-key endpoint (requires Master API Key). Example:\n")
		        fmt.Fprintf(os.Stderr, "    curl -X POST -H \"X-API-Key: YOUR_MASTER_API_KEY\" http://localhost:3000/admin/generate-user-key\n\n\n")	}

	flag.Parse()

	// --- PID File Management ---
	pidFile := filepath.Join(os.TempDir(), "rss.pid")
	if pidStr, readErr := os.ReadFile(pidFile); readErr == nil { // Use readErr for local scope
		if pid, parseErr := strconv.Atoi(string(pidStr)); parseErr == nil {
			// Use gopsutil to check if the process is running
			if proc, err := process.NewProcess(int32(pid)); err == nil {
				if running, _ := proc.IsRunning(); running { // Check if process is actually running
					log.Printf("Found existing process with PID %d. Terminating it.", pid)
					if err := proc.Kill(); err != nil { // Use proc.Kill() from gopsutil
						log.Printf("Failed to kill existing process: %v", err)
					}
					time.Sleep(1 * time.Second)
				}
			}
		}
	}
	if err = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0644); err != nil { // Assign to declared err
		log.Fatalf("Failed to write PID file: %v", err)
	}
	defer os.Remove(pidFile)


	// --- End PID File Management ---

	// Ensure the selected download directory exists.
	log.Printf("Using download directory: %s", *downloadDir)
	if err := os.MkdirAll(*downloadDir, 0755); err != nil {
		log.Fatalf("Failed to create download directory: %v", err)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	for {
		log.Println("Starting server...")
		ctx, cancel := context.WithCancel(context.Background())
		restartChan := make(chan bool, 1)

		// Determine the actual base URL to use for internal ffmpeg/ffprobe calls
		actualBaseURL := *baseURL
		if actualBaseURL == "" {
			scheme := "http"
			if *tlsPort > 0 && *tlsCert != "" && *tlsKey != "" {
				scheme = "https"
			}
			displayPort := *port
			if scheme == "https" {
				displayPort = *tlsPort
			}
			actualBaseURL = fmt.Sprintf("%s://localhost:%d", scheme, displayPort)
		}

		client, err := NewTorrentClient(ctx, *downloadDir, restartChan, *port, *globalFileCleanupExpire, *globalFileCleanupInterval, actualBaseURL, "")
		if err != nil {
			log.Fatalf("Failed to create torrent client: %v", err)
		}

		admin := admin.New(client.db, client.apiKey)

		if *cleanupInactiveAfter > 0 {
			log.Printf("Automatic cleanup of torrents inactive for over %v is enabled.", *cleanupInactiveAfter)
			// Check for inactive torrents every 5 minutes.
			go client.periodicCleanup(5*time.Minute, *cleanupInactiveAfter)
		}

		if *cleanupFilesExpire > 0 {
			log.Printf("Performing one-off file cleanup on startup for items older than %v.", *cleanupFilesExpire)
			deletedCount, err := client.performGlobalFileCleanup(*cleanupFilesExpire)
			if err != nil {
				log.Printf("Error during one-off file cleanup: %v", err)
			} else {
				log.Printf("One-off file cleanup completed: %d items deleted.", deletedCount)
			}
		}

		// Start periodic global file cleanup if configured
		if *globalFileCleanupInterval > 0 && *globalFileCleanupExpire > 0 {
			go client.startPeriodicGlobalFileCleanup()
		} else if *globalFileCleanupInterval > 0 && *globalFileCleanupExpire == 0 {
			log.Println("Warning: 'global-file-cleanup-interval' is set, but 'global-file-cleanup-expire' is not. Periodic global file cleanup will not run.")
		}

		// Start periodic task cleanup (remove completed/errored tasks older than 1 hour)
		go func() {
			ticker := time.NewTicker(10 * time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					client.taskManager.CleanupStaleTasks(1 * time.Hour)
				case <-ctx.Done():
					return
				}
			}
		}()

		mux := http.NewServeMux()
		mux.Handle("/", corsMiddleware(http.HandlerFunc(client.rootHandler)))
		mux.Handle("/stream", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.streamHandler))))
		mux.Handle("/files", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.filesHandler))))
		mux.Handle("/metadata", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.metadataHandler))))
		mux.Handle("/status", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.statusHandler))))
		mux.Handle("/restart", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.restartHandler))))
		mux.Handle("/subtitles/extract", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.extractSubtitleHandler))))
		mux.Handle("/subtitles/status", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.subtitleStatusHandler))))
		mux.Handle("/subtitles/download", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.subtitleDownloadHandler))))
		mux.Handle("/probe", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.probeFileHandler))))
		mux.Handle("/add", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.addMagnetHandler))))
		mux.Handle("/fetch-torrent-url", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.fetchTorrentURLHandler))))
		mux.Handle("/cleanup-files", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.cleanupFilesHandler))))

		mux.Handle("/user/api-key-status", corsMiddleware(client.authMiddleware(http.HandlerFunc(client.userAPIKeyStatusHandler))))
		mux.Handle("/extension/version", corsMiddleware(http.HandlerFunc(client.extensionVersionHandler)))

		admin.RegisterHandlers(mux)

		httpServer := &http.Server{Addr: ":" + strconv.Itoa(*port), Handler: mux}

		killProcessOnPort(*port)
		go func() {
			log.Printf("HTTP server listening on port %d", *port)
			if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("HTTP server error: %v", err)
			}
		}()

		var tlsServer *http.Server
		tlsEnabled := *tlsPort > 0 && *tlsCert != "" && *tlsKey != ""
		if tlsEnabled {
			tlsServer = &http.Server{Addr: ":" + strconv.Itoa(*tlsPort), Handler: mux}
			killProcessOnPort(*tlsPort)
			go func() {
				log.Printf("HTTPS server listening on port %d", *tlsPort)
				if err := tlsServer.ListenAndServeTLS(*tlsCert, *tlsKey); err != nil && err != http.ErrServerClosed {
					log.Fatalf("HTTPS server error: %v", err)
				}
			}()
		}

		log.Printf("Server %s ready", AppVersion)
		log.Printf("Subtitle Feature Version: %s", SubtitleFeatureVersion)
		log.Println("Available endpoints: /stream, /files, /metadata, /status, /restart, /fetch-torrent-url, /cleanup-files, /extension/version")
		log.Println("Chrome Extension API is also available for a better user experience.")

		select {
		case <-sigChan:
			log.Println("Hard termination triggered by signal. Killing process.")
			os.Remove(pidFile)
			os.Exit(0)
		case <-restartChan:
			log.Println("Restarting server...")
			client.Close()
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := httpServer.Shutdown(shutdownCtx); err != nil {
				log.Printf("HTTP server shutdown error: %v", err)
			}
			if tlsServer != nil {
				if err := tlsServer.Shutdown(shutdownCtx); err != nil {
					log.Printf("HTTPS server shutdown error: %v", err)
				}
			}
			shutdownCancel()
			cancel()
			log.Println("Waiting a moment before restarting...")
			time.Sleep(1 * time.Second)
			// Continue to the next iteration of the loop
		}
	}
}
