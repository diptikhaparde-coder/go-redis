@@ -10,6 +10,7 @@
 import (
     "context"
     "errors"
+    "sync"
     "time"

     "github.com/go-redis/redis/v8/internal"
@@ -25,6 +26,7 @@
 type PubSub struct {
     client *Client

+    mu sync.Mutex
     conn *conn
     channels map[string]struct{}
     patterns map[string]struct{}
@@ -40,6 +42,7 @@
 func (ps *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
     select {
     case <-ctx.Done():
+        return nil, ctx.Err()
     default:
     }

     ps.mu.Lock()
     if ps.conn == nil {
         ps.mu.Unlock()
         return nil, errors.New("pubsub: connection is closed")
     }
     ps.mu.Unlock()

     for {
         select {
         case <-ctx.Done():
+            return nil, ctx.Err()
         case msg, ok := <-ps.conn.messages:
             if !ok {
                 // Connection was closed
                 return nil, errors.New("pubsub: connection is closed")
             }
             return msg, nil
         }
     }
 }

 func (ps *PubSub) receive(ctx context.Context) {
     for {
         select {
         case <-ctx.Done():
+            return
         default:
         }

         ps.mu.Lock()
         if ps.conn == nil {
             ps.mu.Unlock()
             return
         }
         ps.mu.Unlock()

         // Read messages from the connection
         for {
             select {
             case <-ctx.Done():
+                return
             default:
             }

             msg, err := ps.conn.readMessage(ctx)
             if err != nil {
                 // Handle read error, e.g., reconnect
                 ps.reconnect(ctx)
                 break
             }
             ps.conn.messages <- msg
         }
     }
 }

 func (ps *PubSub) reconnect(ctx context.Context) {
     ps.mu.Lock()
     defer ps.mu.Unlock()

     if ps.conn != nil {
         ps.conn.close()
         ps.conn = nil
     }

     for {
         select {
         case <-ctx.Done():
+            return
         default:
         }

         newConn, err := ps.client.connect(ctx)
         if err != nil {
             // Log error and retry after a delay
             time.Sleep(1 * time.Second)
             continue
         }

         ps.conn = newConn
         // Re-subscribe to channels and patterns
         if err := ps.resubscribe(ctx); err != nil {
             // Log error and retry after a delay
             time.Sleep(1 * time.Second)
             continue
         }

         return
     }
 }
```

### Explanation:
1. **Context Cancellation Handling**:
   - In `ReceiveMessage(ctx)`, `receive(ctx)`, and `reconnect(ctx)`, we added `select` statements to check for `ctx.Done()` and return early if the context is cancelled.
   - This ensures that the functions do not block indefinitely and return with the appropriate context error.

2. **Mutex Locking**:
   - Ensured that the `mu` mutex is not held indefinitely by adding `return` statements in the `reconnect` and `receive` loops when the context is cancelled.

3. **Goroutine Cleanup**:
   - By returning early from the `receive` and `reconnect` functions when the context is cancelled, we prevent goroutines from leaking.

This patch should resolve the concurrency issue and meet the acceptance criteria.