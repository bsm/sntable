module github.com/bsm/sntable/bench

go 1.26

replace github.com/bsm/sntable => ../

require (
	github.com/bsm/sntable v0.1.1
	github.com/golang/leveldb v0.0.0-20170107010102-259d9253d719
	github.com/syndtr/goleveldb v1.0.0
)

require (
	github.com/golang/snappy v0.0.0-20180518054509-2e65f85255db // indirect
	github.com/klauspost/compress v1.19.0 // indirect
	golang.org/x/net v0.0.0-20190607181551-461777fb6f67 // indirect
	golang.org/x/sys v0.0.0-20190610081024-1e42afee0f76 // indirect
)
