// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"

	"github.com/volcengine/ark-runtime-go/arkruntime"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/systemone"
)

func main() {
	client := arkruntime.NewVolcClientWithApiKey(os.Getenv("ARK_API_KEY"))
	request := &systemone.SystemOneRequest{
		Model: systemone.ModelID(os.Getenv("ARK_MODEL")),
		State: systemone.NewStringState("The cup is broken."),
		Questions: systemone.Questions{
			"damaged": {OneOf: systemone.NewNoulQuestionQuestionSum(systemone.NoulQuestion{
				Type:         systemone.NoulQuestionTypeNoul,
				Instructions: systemone.NewOptNullableInstructions(systemone.NewStringNullableInstructions("Is the cup damaged?")),
			})},
		},
	}
	response, err := client.EvaluateSystemOne(context.Background(), request,
		arkruntime.WithCustomHeader("ark-beta-systemone-api", "true"))
	if err != nil {
		panic(err)
	}
	// Each answer is a union; read it with the getter for the question's type.
	damaged, ok := response.Answers["damaged"].OneOf.GetNoulAnswer()
	if !ok {
		panic("expected a noul answer for \"damaged\"")
	}
	fmt.Println("damaged:", damaged.Noul)
	// Identical to the X-Request-Id response header.
	fmt.Println("Request ID:", response.ID)
	fmt.Println("Input tokens:", response.Usage.InputTokens,
		"of which cached:", response.Usage.InputTokensDetails.CachedTokens)
}
