import gleam/list
import vectum/source_worker

pub fn socket_start_retry_delay_sequence_is_capped_test() {
  let delays =
    list.map([1, 2, 3, 4, 5, 6, 7, 20], fn(failures) {
      source_worker.socket_start_retry_delay_ms(failures)
    })
  assert delays == [250, 500, 1000, 2000, 4000, 5000, 5000, 5000]
  assert source_worker.socket_start_retry_delay_ms(0) == 250
  assert source_worker.socket_start_retry_delay_ms(-1) == 250
}
