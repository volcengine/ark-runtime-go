// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/volcengine/ark-runtime-go/arkruntime"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/audiogeneration"
)

func main() {
	scene := flag.String("scene", "reference", "reference, separation, or dubbing")
	flag.Parse()
	request := &audiogeneration.AudioGenerationRequest{
		Model: audiogeneration.NonEmptyString(requiredEnv("ARK_MODEL")),
	}
	switch *scene {
	case "reference", "separation":
		role := audiogeneration.AudioRoleReferenceAudio
		prompt := "Hello, welcome to Ark."
		if *scene == "separation" {
			role = audiogeneration.AudioRoleSeparateAudio
			prompt = "Separate speech and background music"
		}
		request.Content = append(request.Content, audiogeneration.Content{
			OneOf: audiogeneration.NewTextContentContentSum(audiogeneration.TextContent{
				Type: audiogeneration.TextContentTypeText,
				Text: audiogeneration.NonEmptyString(prompt),
			}),
		})
		request.Content = append(request.Content, audiogeneration.Content{
			OneOf: audiogeneration.NewAudioContentContentSum(audiogeneration.AudioContent{
				Type:     audiogeneration.AudioContentTypeAudioURL,
				AudioURL: audiogeneration.AudioURL{URL: audiogeneration.NonEmptyString(requiredEnv("ARK_AUDIO_URL"))},
				Role:     role,
			}),
		})
	case "dubbing":
		request.Content = []audiogeneration.Content{{
			OneOf: audiogeneration.NewVideoContentContentSum(audiogeneration.VideoContent{
				Type:     audiogeneration.VideoContentTypeVideoURL,
				VideoURL: audiogeneration.VideoURL{URL: audiogeneration.NonEmptyString(requiredEnv("ARK_VIDEO_URL"))},
				Role:     audiogeneration.VideoRoleDubbingVideo,
			}),
		}}
		request.DubbingConfig = audiogeneration.NewOptNilDubbingConfig(audiogeneration.DubbingConfig{
			TargetLanguage: audiogeneration.TargetLanguageEn,
		})
		request.Include = audiogeneration.NewOptNilIncludeArray([]audiogeneration.Include{
			audiogeneration.IncludeVideoURL, audiogeneration.IncludeSubtitlesSrt,
		})
	default:
		log.Fatalf("unsupported scene %q; use reference, separation, or dubbing", *scene)
	}

	client := arkruntime.NewVolcClientWithApiKey(requiredEnv("ARK_API_KEY"))
	response, err := client.GenerateAudio(context.Background(), request)
	if err != nil {
		log.Fatal(err)
	}
	data, err := json.MarshalIndent(response, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(data))
}

func requiredEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		log.Fatalf("set %s before running this example", name)
	}
	return value
}
