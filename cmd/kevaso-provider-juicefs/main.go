// Command kevaso-provider-juicefs is Kevaso's JuiceFS provider, one program with two sides, which
// kevasod runs from the Provider (provider.yaml):
//
//	kevaso-provider-juicefs controller --socket /run/kevaso/providers/juicefs/controller.sock --config FILE
//	kevaso-provider-juicefs node       --socket /run/kevaso/providers/juicefs/node.sock       --config FILE
//	kevaso-provider-juicefs version
//
// Both serve one KSI storage driver, juicefs. The controller side formats each StorageClass's
// JuiceFS file system once and creates and deletes the volumes' folders; the node side mounts a
// volume's folder where kevasod asks. Both run the juicefs command (on PATH, or the config's
// juicefsBinary) with the StorageClass's secret in its environment, never its arguments.
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"kevaso.com/core/sdk/provider"
	"kevaso.com/provider-juicefs/juicefs"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Println(juicefs.Version)
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "keep" {
		// A replicated volume's keeper, started by the node side (juicefs.SpawnKeeper).
		os.Exit(juicefs.KeepMain())
	}
	provider.Main(juicefs.Name, juicefs.Version, sides())
}

func sides() provider.Sides {
	return provider.Sides{
		Controller: func(_ context.Context, c provider.Config) (any, error) {
			cfg, err := juicefs.ConfigFrom(c)
			if err != nil {
				return nil, err
			}
			p := juicefs.New(cfg, cfg.Runner())
			p.Log = log.Printf
			return p, nil
		},
		Node: func(_ context.Context, c provider.Config) (any, error) {
			cfg, err := juicefs.ConfigFrom(c)
			if err != nil {
				return nil, err
			}
			n := juicefs.NewNode(cfg, cfg.Runner())
			n.Log = log.Printf
			return n, nil
		},
	}
}
