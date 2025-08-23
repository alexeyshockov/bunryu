import multiprocessing as mp
import time

from bunryu.concurrent import _process as process_channels
from bunryu.concurrent._base import ClosedResourceError, EndOfChannel


# Module-level functions for multiprocessing (must be picklable)

def sender_task_basic(send_channel):
    send_channel.put(42)
    for i in range(5):
        send_channel.put(i)
    send_channel.close()


def receiver_task_basic(receive_channel, results_queue):
    results = []
    try:
        # Get the first item
        results.append(receive_channel.get())
        # Get the next 5 items
        for _ in range(5):
            results.append(receive_channel.get())
    except EndOfChannel:
        pass
    finally:
        receive_channel.close()
        results_queue.put(results)


def send_messages_multiple(send_channel, sender_id):
    for i in range(3):
        send_channel.put(f"sender{sender_id}-msg{i}")
        time.sleep(0.01)  # Small delay to mix messages
    send_channel.close()


def receive_all_multiple(receive_channel, results_queue):
    results = []
    try:
        while True:
            results.append(receive_channel.get())
    except EndOfChannel:
        pass
    finally:
        receive_channel.close()
        results_queue.put(results)


def send_messages_single(send_channel):
    for i in range(30):
        send_channel.put(i)
        time.sleep(0.001)  # Small delay to allow receivers to compete
    send_channel.close()


def receive_messages_single(receive_channel, receiver_id, results_queue):
    results = []
    try:
        while True:
            value = receive_channel.get()
            results.append(value)
    except EndOfChannel:
        pass
    finally:
        receive_channel.close()
        results_queue.put((receiver_id, results))


def sender_task_end_of_channel(send_channel, sender_id):
    send_channel.put(sender_id)
    if sender_id == 2:
        send_channel.put(3)  # sender2 sends an extra message
    send_channel.close()


def receiver_task_end_of_channel(receive_channel, results_queue):
    results = []
    end_of_channel_received = False
    try:
        while True:
            item = receive_channel.get()
            results.append(item)
    except EndOfChannel:
        end_of_channel_received = True
    finally:
        receive_channel.close()
        results_queue.put((results, end_of_channel_received))


def test_closed_sender_func(send_channel, results_queue):
    send_channel.close()
    try:
        send_channel.put(42)
        results_queue.put("no exception")
    except ClosedResourceError:
        results_queue.put("got ClosedResourceError")


def test_closed_receiver_func(receive_channel, results_queue):
    receive_channel.close()
    try:
        receive_channel.get()
        results_queue.put("no exception")
    except ClosedResourceError:
        results_queue.put("got ClosedResourceError")


def sender_task_buffering(send_channel):
    # Send items before any receiver exists
    send_channel.put(42)
    send_channel.put(43)
    send_channel.close()


def receiver_task_buffering(receive_channel, results_queue):
    received = []
    try:
        while True:
            item = receive_channel.get()
            received.append(item)
    except EndOfChannel:
        pass
    finally:
        receive_channel.close()
        results_queue.put(received)


def delayed_sender_blocking(send_channel, delay_queue):
    # Wait for signal to start
    delay_queue.get()
    send_channel.put("delayed message")
    send_channel.close()


def receiver_task_blocking(receive_channel, results_queue, ready_queue):
    # Signal that receiver is ready
    ready_queue.put("ready")
    
    received = []
    try:
        # This should block until sender sends
        item = receive_channel.get()
        received.append(item)
    except EndOfChannel:
        pass
    finally:
        receive_channel.close()
        results_queue.put(received)


def sender_work_stress(send_channel, sender_id, messages_per_sender):
    for i in range(messages_per_sender):
        send_channel.put(sender_id * 1000 + i)
    send_channel.close()


def receiver_work_stress(receive_channel, results_queue):
    received = []
    try:
        while True:
            item = receive_channel.get()
            received.append(item)
    except EndOfChannel:
        pass
    finally:
        receive_channel.close()
        results_queue.put(received)


def single_exchange_cleanup(send_channel, receive_channel, results_queue):
    send_channel.put(42)
    result = receive_channel.get()
    send_channel.close()
    receive_channel.close()
    results_queue.put(result)


def check_end_of_channel_cleanup(receive_channel, results_queue):
    with receive_channel:
        try:
            receive_channel.get()
            results_queue.put("no exception")
        except EndOfChannel:
            results_queue.put("got EndOfChannel")


# Test functions

def test_basic_send_receive():
    """Test basic send and receive operations."""
    channel = process_channels.Channel[int]()
    
    send_channel = channel.open_sender()
    receive_channel = channel.open_receiver()
    results_queue = mp.SimpleQueue()
    
    sender = mp.Process(target=sender_task_basic, args=(send_channel,))
    receiver = mp.Process(target=receiver_task_basic, args=(receive_channel, results_queue))
    
    sender.start()
    receiver.start()
    
    sender.join()
    receiver.join()
    
    results = results_queue.get()
    assert results == [42, 0, 1, 2, 3, 4]


def test_multiple_senders_single_receiver():
    """Test multiple senders with a single receiver."""
    channel = process_channels.Channel[str]()
    
    # Create channels
    send_channels = [channel.open_sender() for _ in range(3)]
    receive_channel = channel.open_receiver()
    results_queue = mp.SimpleQueue()
    
    # Start sender processes
    senders = []
    for i, send_channel in enumerate(send_channels):
        p = mp.Process(target=send_messages_multiple, args=(send_channel, i))
        p.start()
        senders.append(p)
    
    # Start receiver process
    receiver = mp.Process(target=receive_all_multiple, args=(receive_channel, results_queue))
    receiver.start()
    
    # Wait for all processes
    for p in senders:
        p.join()
    receiver.join()
    
    results = results_queue.get()
    
    # Should have received all messages
    assert len(results) == 9
    # Check that we got messages from all senders
    for i in range(3):
        sender_msgs = [msg for msg in results if msg.startswith(f"sender{i}")]
        assert len(sender_msgs) == 3


def test_single_sender_multiple_receivers():
    """Test single sender with multiple receivers."""
    channel = process_channels.Channel[int]()
    
    # Create channels
    send_channel = channel.open_sender()
    receive_channels = [channel.open_receiver() for _ in range(3)]
    results_queue = mp.SimpleQueue()
    
    # Start sender process
    sender = mp.Process(target=send_messages_single, args=(send_channel,))
    sender.start()
    
    # Start receiver processes
    receivers = []
    for i, receive_channel in enumerate(receive_channels):
        p = mp.Process(target=receive_messages_single, args=(receive_channel, i, results_queue))
        p.start()
        receivers.append(p)
    
    # Wait for all processes
    sender.join()
    for p in receivers:
        p.join()
    
    # Collect results
    all_results = {}
    for _ in range(3):
        receiver_id, results = results_queue.get()
        all_results[receiver_id] = results
    
    # Check that all messages were received (distributed among receivers)
    all_received = []
    for receiver_results in all_results.values():
        all_received.extend(receiver_results)
    
    assert sorted(all_received) == list(range(30))
    # Each receiver should have gotten some messages
    for receiver_results in all_results.values():
        assert len(receiver_results) > 0


def test_end_of_channel():
    """Test that receivers get EndOfChannel when all senders close."""
    channel = process_channels.Channel[int]()
    
    # Create channels
    send_channels = [channel.open_sender() for _ in range(2)]
    receive_channel = channel.open_receiver()
    results_queue = mp.SimpleQueue()
    
    # Start sender processes
    senders = []
    for i, send_channel in enumerate(send_channels):
        p = mp.Process(target=sender_task_end_of_channel, args=(send_channel, i + 1))
        p.start()
        senders.append(p)
    
    # Start receiver process
    receiver = mp.Process(target=receiver_task_end_of_channel, args=(receive_channel, results_queue))
    receiver.start()
    
    # Wait for all processes
    for p in senders:
        p.join()
    receiver.join()
    
    results, end_of_channel_received = results_queue.get()
    
    # Should have received messages from both senders
    assert sorted(results) == [1, 2, 3]
    # Should have received EndOfChannel
    assert end_of_channel_received


def test_closed_channel_errors():
    """Test operations on closed channels raise errors."""
    channel = process_channels.Channel[int]()
    
    # Test closed sender
    send_channel = channel.open_sender()
    results_queue = mp.SimpleQueue()
    p = mp.Process(target=test_closed_sender_func, args=(send_channel, results_queue))
    p.start()
    p.join()
    assert results_queue.get() == "got ClosedResourceError"
    
    # Test closed receiver
    receive_channel = channel.open_receiver()
    results_queue = mp.SimpleQueue()
    p = mp.Process(target=test_closed_receiver_func, args=(receive_channel, results_queue))
    p.start()
    p.join()
    assert results_queue.get() == "got ClosedResourceError"


def test_no_receivers_buffering():
    """Test that sending without receivers buffers items."""
    channel = process_channels.Channel[int]()
    
    # Open sender and send items
    send_channel = channel.open_sender()
    sender = mp.Process(target=sender_task_buffering, args=(send_channel,))
    sender.start()
    sender.join()
    
    # Now open receiver and verify it gets buffered items
    receive_channel = channel.open_receiver()
    results_queue = mp.SimpleQueue()
    receiver = mp.Process(target=receiver_task_buffering, args=(receive_channel, results_queue))
    receiver.start()
    receiver.join()
    
    received = results_queue.get()
    assert received == [42, 43]


def test_blocking_receive():
    """Test that receive blocks until item is available."""
    channel = process_channels.Channel[str]()
    
    # Create channels and queues
    send_channel = channel.open_sender()
    receive_channel = channel.open_receiver()
    results_queue = mp.SimpleQueue()
    ready_queue = mp.SimpleQueue()
    delay_queue = mp.SimpleQueue()
    
    # Start receiver first (will block)
    receiver = mp.Process(target=receiver_task_blocking, args=(receive_channel, results_queue, ready_queue))
    receiver.start()
    
    # Wait for receiver to be ready
    ready_queue.get()
    
    # Start sender after receiver is blocking
    sender = mp.Process(target=delayed_sender_blocking, args=(send_channel, delay_queue))
    sender.start()
    
    # Signal sender to proceed after a small delay
    time.sleep(0.1)
    delay_queue.put("go")
    
    # Wait for both processes
    sender.join()
    receiver.join()
    
    # Check results
    received = results_queue.get()
    assert received == ["delayed message"]


def test_concurrent_stress():
    """Stress test with many concurrent senders and receivers."""
    channel = process_channels.Channel[int]()
    num_senders = 5
    num_receivers = 3
    messages_per_sender = 50  # Reduced from thread test due to process overhead
    
    # Create channels
    send_channels = [channel.open_sender() for _ in range(num_senders)]
    receive_channels = [channel.open_receiver() for _ in range(num_receivers)]
    
    # Create results queue
    results_queue = mp.SimpleQueue()
    
    # Start all processes
    processes = []
    
    # Start senders
    for i, send_channel in enumerate(send_channels):
        p = mp.Process(target=sender_work_stress, args=(send_channel, i, messages_per_sender))
        p.start()
        processes.append(p)
    
    # Start receivers
    for receive_channel in receive_channels:
        p = mp.Process(target=receiver_work_stress, args=(receive_channel, results_queue))
        p.start()
        processes.append(p)
    
    # Wait for all processes
    for p in processes:
        p.join()
    
    # Collect all results
    all_received = []
    for _ in range(num_receivers):
        received = results_queue.get()
        all_received.extend(received)
    
    # Verify all messages were received
    assert len(all_received) == num_senders * messages_per_sender
    
    # Verify all messages are unique and accounted for
    expected = []
    for sender_id in range(num_senders):
        for i in range(messages_per_sender):
            expected.append(sender_id * 1000 + i)
    
    assert sorted(all_received) == sorted(expected)


def test_channel_cleanup():
    """Test that channels clean up properly when references are dropped."""
    channel = process_channels.Channel[int]()
    
    # Run multiple iterations
    for _ in range(5):
        send_channel = channel.open_sender()
        receive_channel = channel.open_receiver()
        results_queue = mp.SimpleQueue()
        
        p = mp.Process(target=single_exchange_cleanup, args=(send_channel, receive_channel, results_queue))
        p.start()
        p.join()
        
        assert results_queue.get() == 42
    
    # Verify state is clean
    # Note: We can't directly check the state in the parent process
    # because it's managed by the child processes
    # But we can verify that new channels work correctly
    send_channel = channel.open_sender()
    receive_channel = channel.open_receiver()
    send_channel.close()
    
    # Should get EndOfChannel since no senders are open
    results_queue = mp.SimpleQueue()
    p = mp.Process(target=check_end_of_channel_cleanup, args=(receive_channel, results_queue))
    p.start()
    p.join()
    
    assert results_queue.get() == "got EndOfChannel"


if __name__ == "__main__":
    test_basic_send_receive()
    print("✓ test_basic_send_receive")
    
    test_multiple_senders_single_receiver()
    print("✓ test_multiple_senders_single_receiver")
    
    test_single_sender_multiple_receivers()
    print("✓ test_single_sender_multiple_receivers")
    
    test_end_of_channel()
    print("✓ test_end_of_channel")
    
    test_closed_channel_errors()
    print("✓ test_closed_channel_errors")
    
    test_no_receivers_buffering()
    print("✓ test_no_receivers_buffering")
    
    test_blocking_receive()
    print("✓ test_blocking_receive")
    
    test_concurrent_stress()
    print("✓ test_concurrent_stress")
    
    test_channel_cleanup()
    print("✓ test_channel_cleanup")
    
    print("\nAll tests passed!")
