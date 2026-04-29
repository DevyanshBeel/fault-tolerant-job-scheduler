# TODO: Implement integration tests that spin up an in-process master and
#       multiple worker threads, kill one mid-job, and assert the orphaned
#       job is re-queued and completed by a surviving worker within a
#       bounded timeout.
