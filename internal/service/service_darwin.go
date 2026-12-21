package service

func newPlatformManager(options Options) Manager {
	return NewLaunchdManager(options)
}
