package sink

import "github.com/streamingfast/logging"

var zlog, tracer = logging.PackageLogger("sink-tests", "github.com/streamingfast/substreams-sink/tests")

func init() {
	logging.InstantiateLoggers()
}
