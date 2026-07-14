package viper

import (
	"log"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// WatchConfig starts watching the config file for changes.
func WatchConfig() { supportedViper.WatchConfig() }

// WatchConfig starts watching the config file for changes.
func (v *Viper) WatchConfig() {
	initWatcher(v)
}

func initWatcher(v *Viper) {
	if v.configFile == "" {
		return
	}

	go func() {
		watcher, err := fsnotify.NewWatcher()
		if err != nil {
			log.Fatal(err)
		}
		defer watcher.Close()

		// we have to watch the interface, but only care about the config file
		filename := filepath.Clean(v.configFile)
		configDir, _ := filepath.Split(filename)
		realConfigFile, _ := filepath.EvalSymlinks(filename)

		eventsWG := &sync.WaitGroup{}
		eventsWG.Add(1)
		go func() {
			var (
				timer     *time.Timer
				timerChan <-chan time.Time
				lastEvent fsnotify.Event
			)
			defer func() {
				if timer != nil {
					timer.Stop()
				}
				eventsWG.Done()
			}()
			for {
				select {
				case event, ok := <-watcher.Events:
					if !ok {
						return
					}
					currentConfigFile, _ := filepath.EvalSymlinks(filename)
					// we only care about the config file with the right name
					if filepath.Clean(event.Name) == filename || filepath.Clean(event.Name) == realConfigFile || currentConfigFile == realConfigFile {
						if event.Op&fsnotify.Write == fsnotify.Write || event.Op&fsnotify.Create == fsnotify.Create || event.Op&fsnotify.Rename == fsnotify.Rename {
							lastEvent = event
							if timer != nil {
								timer.Stop()
							}
							timer = time.NewTimer(100 * time.Millisecond)
							timerChan = timer.C
						}
					}
				case <-timerChan:
					timerChan = nil
					timer = nil
					err := v.ReadInConfig()
					if err == nil && v.onConfigChange != nil {
						v.onConfigChange(lastEvent)
					}
				case err, ok := <-watcher.Errors:
					if !ok {
						return
					}
					log.Printf("error: %v\n", err)
				}
			}
		}()

		watcher.Add(configDir)
		eventsWG.Wait()
	}()
}
