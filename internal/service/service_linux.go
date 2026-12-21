package service

func newPlatformManager(options Options) Manager {
	return NewSystemdManager(options)
}
