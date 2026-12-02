package application

// Satisfy runs validation units in order and returns the first error unchanged.
func Satisfy(units ...func() error) error {
	for _, unit := range units {
		if err := unit(); err != nil {
			return err
		}
	}
	return nil
}
