package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"cloud.google.com/go/storage/experimental"
)

func main() {
	bucketName := flag.String("bucket", "mohitkyadav-zonal-usw4a-a", "Name of the GCS bucket")
	objectList := flag.String("objects", "seq_read.0.0.size-100G,seq_read.0.0.size-20G", "Comma separated list of object names")
	numReaders := flag.Int("num_readers", 1, "Number of readers (must be > 0)")
	numIterations := flag.Int("num_iterations", 1, "Number of iterations for each object")
	protocol := flag.String("protocol", "grpc", "Protocol to use (http or grpc)")
	outputDirName := flag.String("output-dir-name", "", "Directory to output results")

	flag.Parse()

	if *bucketName == "" {
		log.Fatal("Error: --bucket flag is required")
	}
	if *objectList == "" {
		log.Fatal("Error: --objects flag is required")
	}
	if *numReaders <= 0 {
		log.Fatal("Error: --num_readers must be > 0")
	}

	if *numIterations <= 0 {
		log.Fatal("Error: --num_iterations must be > 0")
	}

	objects := strings.Split(*objectList, ",") // This line is not present in the original file.
	if len(objects) == 0 {
		log.Fatal("Error: No objects provided")
	}

	var out io.Writer = os.Stdout
	if *outputDirName != "" {
		err := os.MkdirAll(*outputDirName, 0755)
		if err != nil {
			log.Fatalf("Failed to create output directory: %v", err)
		}
		f, err := os.Create(filepath.Join(*outputDirName, "reader-creation-time.text"))
		if err != nil {
			log.Fatalf("Failed to create output file: %v", err)
		}
		defer f.Close()
		out = f
	}

	ctx := context.Background()
	var client *storage.Client
	var err error
	if *protocol == "http" {
		client, err = storage.NewClient(ctx)
	} else {
		client, err = storage.NewGRPCClient(ctx, experimental.WithGRPCBidiReads())
	}
	if err != nil {
		log.Fatalf("Failed to create storage client: %v", err)
	}
	defer client.Close()

	fmt.Fprintf(out, "Running experiment on bucket: %s\n", *bucketName)

	for _, obj := range objects {
		obj = strings.TrimSpace(obj)
		if obj == "" {
			continue
		}
		performExperiment(ctx, client, *bucketName, obj, *numReaders, *numIterations, out)
	}
}

func performExperiment(ctx context.Context, client *storage.Client, bucket, object string, numReaders, numIterations int, out io.Writer) {
	attrs, err := client.Bucket(bucket).Object(object).Attrs(ctx)
	if err != nil {
		log.Printf("Failed to get object attributes for %s: %v", object, err)
		return
	}

	fmt.Fprintf(out, " - Processing object: %s (size: %d) with %d reader creations\n", object, attrs.Size, numReaders)

	for iter := range numIterations {
		fmt.Fprintf(out, "Running iteration: %d\n", iter+1)
		var readHandle []byte
		var err error
		var millis int
		totalTime := 0
		fmt.Fprintln(out, "Reader creation time in milliseconds:")
		for i := 0; i < numReaders; i++ {
			start := time.Now()
			readHandle, millis, err = createRandomRangeReader(ctx, client, bucket, object, attrs.Size, readHandle)
			elapsed := time.Since(start)
			totalTime += int(elapsed.Milliseconds())
			if err != nil {
				log.Printf("Failed to create reader %d: %v", i, err)
				continue
			}
			fmt.Fprintf(out, "%dth reader creation time: %dms\n", i+1, millis)
		}

		fmt.Fprintf(out, "   Iteration %d: (Avg: %v ms)\n", iter+1, totalTime/numReaders)
	}
}

func createRandomRangeReader(ctx context.Context, client *storage.Client, bucket, object string, size int64, readHandle []byte) ([]byte, int, error) {
	// Initialising the starting offset and the length to be read by the reader.
	start := int64(0)
	length := int64(1024 * 1024 * 16)

	if size > 0 {
		start = rand.Int63n(size)
	}

	if start+length > size {
		length = size - start
	}

	obj := client.Bucket(bucket).Object(object)

	// Insert ReadHandle into objectHandle if present.
	// Objects that have been opened can be opened again using readHandle at lower latency.
	if len(readHandle) > 0 {
		obj = obj.ReadHandle(readHandle)
	}
	// NewRangeReader creates a "storage.Reader" object.
	t0 := time.Now()
	rc, err := obj.NewRangeReader(ctx, start, length)
	millis := int(time.Since(t0).Milliseconds())
	if err != nil {
		return nil, 0, err
	}
	defer rc.Close()

	return rc.ReadHandle(), millis, nil
}
