package admin

import (
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lotusdblabs/lotusdb/v2"
)

//go:embed admin.html
var adminHTML []byte

const allUserAPIKeysMapDBKey = "all_user_api_keys_map"

type APIKeyData struct {
	ID        string    `json:"id"`
	Key       string    `json:"key"`
	CreatedAt time.Time `json:"createdAt"`
}

type Admin struct {
	db        *lotusdb.DB
	masterKey string
}

func New(db *lotusdb.DB, masterKey string) *Admin {
	return &Admin{db: db, masterKey: masterKey}
}

func (a *Admin) RegisterHandlers(mux *http.ServeMux) {
	mux.HandleFunc("/admin", a.adminHandler)
	mux.HandleFunc("/admin/api/keys", a.authMiddleware(a.listUserAPIKeysHandler))
	mux.HandleFunc("/admin/generate-user-key", a.authMiddleware(a.generateUserAPIKeyHandler))
	mux.HandleFunc("/admin/revoke-user-key", a.authMiddleware(a.revokeUserAPIKeyHandler))
	mux.HandleFunc("/admin/extend-user-key", a.authMiddleware(a.extendUserAPIKeyHandler))
}

func (a *Admin) adminHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	w.Write(adminHTML)
}

func (a *Admin) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		requestKey := r.Header.Get("X-API-Key")
		if a.masterKey == "" || requestKey != a.masterKey {
			http.Error(w, "Unauthorized: This endpoint requires the master API key.", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	}
}

func (a *Admin) generateUserAPIKeyHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}

	newKeyBytes := make([]byte, 16)
	if _, err := rand.Read(newKeyBytes); err != nil {
		http.Error(w, "Failed to generate new API key.", http.StatusInternalServerError)
		return
	}
	newAPIKey := hex.EncodeToString(newKeyBytes)

	keyID := uuid.New().String()

	apiKeyData := APIKeyData{
		ID:        keyID,
		Key:       newAPIKey,
		CreatedAt: time.Now(),
	}
	apiKeyBytes, err := json.Marshal(apiKeyData)
	if err != nil {
		log.Printf("CRITICAL: Failed to marshal new user API key data: %v", err)
		http.Error(w, "Failed to serialize new API key data.", http.StatusInternalServerError)
		return
	}

	userAPIKeyDBKey := "user_apikey_" + newAPIKey
	if err := a.db.Put([]byte(userAPIKeyDBKey), apiKeyBytes); err != nil {
		log.Printf("CRITICAL: Failed to persist new user API key to database: %v", err)
		http.Error(w, "Failed to save new API key to the database.", http.StatusInternalServerError)
		return
	}

	var allKeysMap map[string]APIKeyData
	mapBytes, err := a.db.Get([]byte(allUserAPIKeysMapDBKey))
	if err == nil {
		if unmarshalErr := json.Unmarshal(mapBytes, &allKeysMap); unmarshalErr != nil {
			log.Printf("Error unmarshaling all user API keys map during key generation: %v", unmarshalErr)
		}
	}
	if allKeysMap == nil {
		allKeysMap = make(map[string]APIKeyData)
	}
	allKeysMap[keyID] = apiKeyData

	updatedMapBytes, err := json.Marshal(allKeysMap)
	if err != nil {
		log.Printf("CRITICAL: Failed to marshal all user API keys map: %v", err)
	} else {
		if err := a.db.Put([]byte(allUserAPIKeysMapDBKey), updatedMapBytes); err != nil {
			log.Printf("CRITICAL: Failed to save all user API keys map to database: %v", err)
		}
	}

	log.Println("A new user API key has been generated and saved to the database.")

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"message":   "A new user API key has been generated. It will expire in 30 days.",
		"newApiKey": newAPIKey,
	})
}

func (a *Admin) listUserAPIKeysHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Only GET method is allowed", http.StatusMethodNotAllowed)
		return
	}

	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}

	pageSize, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
	if pageSize < 1 || pageSize > 100 {
		pageSize = 10 // Default page size
	}

	searchQuery := r.URL.Query().Get("search")

	var allKeysMap map[string]APIKeyData
	mapBytes, err := a.db.Get([]byte(allUserAPIKeysMapDBKey))
	if err != nil {
		if errors.Is(err, lotusdb.ErrKeyNotFound) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"keys":       []APIKeyData{},
				"totalKeys":  0,
				"page":       1,
				"pageSize":   pageSize,
				"totalPages": 0,
			})
			return
		}
		log.Printf("Error retrieving all user API keys map: %v", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	if err := json.Unmarshal(mapBytes, &allKeysMap); err != nil {
		log.Printf("Error unmarshaling all user API keys map: %v", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	var activeKeys []APIKeyData
	now := time.Now()
	keysModified := false
	for keyID, apiKeyData := range allKeysMap {
		if now.Before(apiKeyData.CreatedAt.Add(30 * 24 * time.Hour)) {
			if searchQuery == "" || strings.Contains(apiKeyData.Key, searchQuery) {
				activeKeys = append(activeKeys, apiKeyData)
			}
		} else {
			log.Printf("Proactively deleting expired API key %s (ID: %s) during list operation.", apiKeyData.Key, keyID)
			delete(allKeysMap, keyID)
			if delErr := a.db.Delete([]byte("user_apikey_" + apiKeyData.Key)); delErr != nil {
				log.Printf("Error deleting expired individual API key %s: %v", apiKeyData.Key, delErr)
			}
			keysModified = true
		}
	}

	if keysModified {
		updatedMapBytes, err := json.Marshal(allKeysMap)
		if err != nil {
			log.Printf("CRITICAL: Failed to marshal all user API keys map after proactive deletion: %v", err)
		} else {
			if err := a.db.Put([]byte(allUserAPIKeysMapDBKey), updatedMapBytes); err != nil {
				log.Printf("CRITICAL: Failed to save all user API keys map after proactive deletion: %v", err)
			}
		}
	}

	totalKeys := len(activeKeys)
	totalPages := (totalKeys + pageSize - 1) / pageSize
	start := (page - 1) * pageSize
	end := start + pageSize
	if start > totalKeys {
		start = totalKeys
	}
	if end > totalKeys {
		end = totalKeys
	}

	pagedKeys := activeKeys[start:end]

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"keys":       pagedKeys,
		"totalKeys":  totalKeys,
		"page":       page,
		"pageSize":   pageSize,
		"totalPages": totalPages,
	})
}

func (a *Admin) revokeUserAPIKeyHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		KeyID string `json:"keyId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	var allKeysMap map[string]APIKeyData
	mapBytes, err := a.db.Get([]byte(allUserAPIKeysMapDBKey))
	if err != nil {
		http.Error(w, "Internal Server Error: Could not retrieve key map.", http.StatusInternalServerError)
		return
	}
	if unmarshalErr := json.Unmarshal(mapBytes, &allKeysMap); unmarshalErr != nil {
		log.Printf("Error unmarshaling key map during revocation: %v", unmarshalErr)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	apiKeyData, found := allKeysMap[req.KeyID]
	if !found {
		http.Error(w, "API Key not found", http.StatusNotFound)
		return
	}

	if err := a.db.Delete([]byte("user_apikey_" + apiKeyData.Key)); err != nil {
		log.Printf("CRITICAL: Failed to delete individual API key %s: %v", apiKeyData.Key, err)
	}

	delete(allKeysMap, req.KeyID)

	updatedMapBytes, err := json.Marshal(allKeysMap)
	if err != nil {
		log.Printf("CRITICAL: Failed to marshal key map after deletion: %v", err)
		http.Error(w, "Internal Server Error: Could not save updated key map.", http.StatusInternalServerError)
		return
	}
	if err := a.db.Put([]byte(allUserAPIKeysMapDBKey), updatedMapBytes); err != nil {
		log.Printf("CRITICAL: Failed to save key map after deletion: %v", err)
		http.Error(w, "Internal Server Error: Could not save updated key map.", http.StatusInternalServerError)
		return
	}

	log.Printf("Successfully revoked API key with ID: %s", req.KeyID)
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"message": "API key successfully revoked."})
}

func (a *Admin) extendUserAPIKeyHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		KeyID string `json:"keyId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	var allKeysMap map[string]APIKeyData
	mapBytes, err := a.db.Get([]byte(allUserAPIKeysMapDBKey))
	if err != nil {
		http.Error(w, "Internal Server Error: Could not retrieve key map.", http.StatusInternalServerError)
		return
	}
	if unmarshalErr := json.Unmarshal(mapBytes, &allKeysMap); unmarshalErr != nil {
		log.Printf("Error unmarshaling key map during extension: %v", unmarshalErr)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	apiKeyData, found := allKeysMap[req.KeyID]
	if !found {
		http.Error(w, "API Key not found", http.StatusNotFound)
		return
	}

	apiKeyData.CreatedAt = time.Now()
	allKeysMap[req.KeyID] = apiKeyData

	updatedMapBytes, err := json.Marshal(allKeysMap)
	if err != nil {
		log.Printf("CRITICAL: Failed to marshal key map after extension: %v", err)
		http.Error(w, "Internal Server Error: Could not save updated key map.", http.StatusInternalServerError)
		return
	}
	if err := a.db.Put([]byte(allUserAPIKeysMapDBKey), updatedMapBytes); err != nil {
		log.Printf("CRITICAL: Failed to save key map after extension: %v", err)
		http.Error(w, "Internal Server Error: Could not save updated key map.", http.StatusInternalServerError)
		return
	}

	apiKeyBytes, err := json.Marshal(apiKeyData)
	if err != nil {
		log.Printf("CRITICAL: Failed to marshal individual key data for extension: %v", err)
	} else {
		if err := a.db.Put([]byte("user_apikey_" + apiKeyData.Key), apiKeyBytes); err != nil {
			log.Printf("CRITICAL: Failed to save individual key data for extension: %v", err)
		}
	}

	log.Printf("Successfully extended API key with ID: %s", req.KeyID)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(apiKeyData)
}
