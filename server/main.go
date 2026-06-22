package main

import (
    "context"
    "log"
    "net"
    "io"
    "time"
    pb "github.com/irajspace/grpc-golang/proto"
    "google.golang.org/grpc"
)



type server struct {
    pb.UnimplementedGreetServiceServer
}

func (s *server) SayHello(
    ctx context.Context,
    req *pb.NoParam,
) (*pb.HelloResponse, error) {
    return &pb.HelloResponse{
        Message: "Hello from gRPC server",
    }, nil
}
// RIGHT: This is the Client Streaming signature
func (s *server) SayHelloClientStreaming(stream pb.GreetService_SayHelloClientStreamingServer) error {
    
    var messages []string

    for {
        // 1. Read the stream one request at a time
        req, err := stream.Recv()
        
        // 2. If the client is done sending, send the single final response and close
        if err == io.EOF {
            return stream.SendAndClose(&pb.MessagesList{
                Messages: messages,
            })
        }
        if err != nil {
            return err
        }

        // 3. Process the incoming message
        messages = append(messages, "Hello " + req.GetName())
    }
}
func (s *server) SayHelloServerStreaming(req *pb.NamesList, stream grpc.ServerStreamingServer[pb.HelloResponse]) error {
	log.Printf("SayHelloServerStreaming invoked with names: %v\n", req.GetNames())

	names := req.GetNames()

	// Loop over the names and send a response back for each one
	for _, name := range names {
		res := &pb.HelloResponse{
			Message: "Hello " + name,
		}

		// Send the response down the pipe
		if err := stream.Send(res); err != nil {
			log.Printf("Error sending to server stream: %v\n", err)
			return err
		}

		// Artificial delay so you can watch them arrive one by one in Postman
		time.Sleep(1 * time.Second)
	}

	// Return nil to signal the stream is finished successfully
	log.Println("Finished sending all server stream responses.")
	return nil
}
func (s *server) SayHelloBidirectionalStreaming(stream grpc.BidiStreamingServer[pb.HelloRequest, pb.HelloResponse]) error {
	log.Println("SayHelloBidirectionalStreaming invoked")

	for {
		// 1. Receive the incoming request
		req, err := stream.Recv()

		// 2. CHECK ERRORS FIRST
		if err == io.EOF {
			// The client is completely done talking.
			// We just return nil to politely hang up our side of the connection.
			log.Println("Client finished stream. Closing server side.")
			return nil
		}
		if err != nil {
			log.Printf("Error reading from bidi stream: %v\n", err)
			return err
		}

		// 3. Process the data (Now we know req is 100% safe to use)
		name := req.GetName()
		log.Printf("Received name: %s\n", name)

		// 4. Build the response
		res := &pb.HelloResponse{
			Message: "Hello " + name,
		}

		// 5. Send the response immediately back down the pipe
		if err := stream.Send(res); err != nil {
			log.Printf("Error sending to bidi stream: %v\n", err)
			return err
		}
	}
}
func main() {
    lis, err := net.Listen("tcp", ":50051")
    if err != nil {
        log.Fatalf("failed to listen: %v", err)
    }

    s := grpc.NewServer()

    pb.RegisterGreetServiceServer(s, &server{})

    log.Printf("server listening at %v", lis.Addr())

    if err := s.Serve(lis); err != nil {
        log.Fatalf("failed to serve: %v", err)
    }
}