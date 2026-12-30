# Notes

Team: Dina Moldakhmet (Solo)

**How to run my image:**

Pull and run the published Docker image:

    docker pull ghcr.io/diiiiiinaa19/cdc-lab2:7cfa5a16ed9ad2766f112fa51df422242b7cc91b
    docker run -p 8000:8000 -e NODE_ID=node-a -e PEERS="" ghcr.io/diiiiiinaa19/cdc-lab2:7cfa5a16ed9ad2766f112fa51df422242b7cc91b

**One design decision and why:**

I used background threads and separate outgoing queues for peer communication. This allows a node to respond to a client immediately without waiting for other nodes. FIFO queues also preserve the order of messages sent to each peer, which is important for reliable communication and snapshot markers.

**One bug I had, how I found it, and a link to the commit that fixed it:**

One bug was that the key-value store supported POST but the specification required PUT requests. I compared the API requirements with the implementation and added a do_PUT handler that reuses the existing request logic. I verified the fix by running the Part 4 tests.

Commit: https://github.com/diiiiiinaa19/cdc-lab2/commit/ed7d093
