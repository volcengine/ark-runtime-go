// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/volcengine/ark-runtime-go/arkruntime"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/seedworld"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: seedworld {create-world|get-world|create-session|get-session|delete-world}")
	}
	client := arkruntime.NewVolcClientWithApiKey(requireEnv("ARK_API_KEY"))
	ctx := context.Background()

	switch os.Args[1] {
	case "create-world":
		text := seedworld.SeedWorldTextContent{
			Type: seedworld.SeedWorldTextContentTypeText,
			Text: requireEnv("ARK_SEED_WORLD_PROMPT"),
		}
		world, err := client.CreateSeedWorld(ctx, &seedworld.CreateSeedWorldRequest{
			Model: requireEnv("ARK_MODEL"),
			Content: []seedworld.SeedWorldInputContent{{
				OneOf: seedworld.NewSeedWorldTextContentSeedWorldInputContentSum(text),
			}},
		})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("World ID: %s\n", world.WorldID)
	case "get-world":
		world, err := client.GetSeedWorld(ctx, requireEnv("ARK_SEED_WORLD_ID"))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("World %s: %s\n", world.WorldID, world.Status)
	case "create-session":
		session, err := client.CreateSeedWorldSession(ctx, &seedworld.CreateSeedWorldSessionRequest{
			WorldID: requireEnv("ARK_SEED_WORLD_ID"),
		})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Session ID: %s\n", session.SessionID)
	case "get-session":
		session, err := client.GetSeedWorldSession(ctx, requireEnv("ARK_SEED_WORLD_SESSION_ID"))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Session %s: %s\n", session.SessionID, session.Status)
		if videoURL, ok := session.Content.VideoURL.Get(); ok {
			fmt.Printf("Video URL: %s\n", videoURL)
		}
	case "delete-world":
		id := requireEnv("ARK_SEED_WORLD_ID")
		if err := client.DeleteSeedWorld(ctx, id); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Deleted World %s\n", id)
	default:
		log.Fatalf("unknown operation %q", os.Args[1])
	}
}

func requireEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		log.Fatalf("set %s", name)
	}
	return value
}
