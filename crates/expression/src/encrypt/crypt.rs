//! go-file: pkg/util/encrypt/crypt.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/encrypt/crypt.go` (D00.3, 7 functions):
//! MySQL `ENCODE()` / `DECODE()` stream cipher.

use tidb_base::Error;

#[derive(Clone, Copy, Default)]
struct RandStruct {
    seed1: u32,
    seed2: u32,
    max_value: u32,
    max_value_dbl: f64,
}

impl RandStruct {
    // go: randStruct.randomInit L1
    fn random_init(&mut self, password: &[u8], length: usize) {
        let mut nr: u32 = 1345345333;
        let mut add: u32 = 7;
        let mut nr2: u32 = 0x12345671;

        for &psw_char in &password[..length] {
            if psw_char == b' ' || psw_char == b'\t' {
                continue;
            }
            let tmp = u32::from(psw_char);
            nr ^= ((nr & 63).wrapping_add(add))
                .wrapping_mul(tmp)
                .wrapping_add(nr.wrapping_shl(8));
            nr2 = nr2.wrapping_add(nr2.wrapping_shl(8) ^ nr);
            add = add.wrapping_add(tmp);
        }

        let seed1 = nr & ((1u32 << 31) - 1);
        let seed2 = nr2 & ((1u32 << 31) - 1);

        // New (MySQL 3.21+) random generation structure initialization
        self.max_value = 0x3FFFFFFF;
        self.max_value_dbl = f64::from(self.max_value);
        self.seed1 = seed1 % self.max_value;
        self.seed2 = seed2 % self.max_value;
    }

    // go: randStruct.myRand L1
    fn my_rand(&mut self) -> f64 {
        self.seed1 = (self.seed1.wrapping_mul(3).wrapping_add(self.seed2)) % self.max_value;
        self.seed2 = (self.seed1.wrapping_add(self.seed2).wrapping_add(33)) % self.max_value;

        f64::from(self.seed1) / self.max_value_dbl
    }
}

struct SqlCrypt {
    rand: RandStruct,
    _org_rand: RandStruct,
    decode_buff: [u8; 256],
    encode_buff: [u8; 256],
    shift: u32,
}

impl Default for SqlCrypt {
    // glue: zero-initialization of Go `var sc sqlCrypt`
    fn default() -> Self {
        Self {
            rand: RandStruct::default(),
            _org_rand: RandStruct::default(),
            decode_buff: [0u8; 256],
            encode_buff: [0u8; 256],
            shift: 0,
        }
    }
}

impl SqlCrypt {
    // go: sqlCrypt.init L1
    fn init(&mut self, password: &[u8], length: usize) {
        self.rand.random_init(password, length);

        for i in 0..=255usize {
            self.decode_buff[i] = i as u8;
        }

        for i in 0..=255usize {
            let idx = (self.rand.my_rand() * 255.0) as u32 as usize;
            self.decode_buff.swap(idx, i);
        }

        for i in 0..=255usize {
            self.encode_buff[usize::from(self.decode_buff[i])] = i as u8;
        }

        self._org_rand = self.rand;
        self.shift = 0;
    }

    // go: sqlCrypt.encode L1
    fn encode(&mut self, data: &mut [u8], length: usize) {
        for b in &mut data[..length] {
            self.shift ^= (self.rand.my_rand() * 255.0) as u32;
            let idx = u32::from(*b);
            *b = self.encode_buff[idx as usize] ^ (self.shift as u8);
            self.shift ^= idx;
        }
    }

    // go: sqlCrypt.decode L1
    fn decode(&mut self, data: &mut [u8], length: usize) {
        for b in &mut data[..length] {
            self.shift ^= (self.rand.my_rand() * 255.0) as u32;
            let idx = u32::from(*b ^ (self.shift as u8));
            *b = self.decode_buff[idx as usize];
            self.shift ^= u32::from(*b);
        }
    }
}

/// Decodes `data` with `password` using the MySQL `DECODE()` algorithm.
// go: SQLDecode L1
pub fn sql_decode(data: &[u8], password: &[u8]) -> Result<Vec<u8>, Error> {
    let mut sc = SqlCrypt::default();
    let mut str_byte = data.to_vec();
    let len = str_byte.len();
    sc.init(password, password.len());
    sc.decode(&mut str_byte, len);
    Ok(str_byte)
}

/// Encodes `data` with `password` using the MySQL `ENCODE()` algorithm.
// go: SQLEncode L1
pub fn sql_encode(data: &[u8], password: &[u8]) -> Result<Vec<u8>, Error> {
    let mut sc = SqlCrypt::default();
    let mut crypt_str_byte = data.to_vec();
    let len = crypt_str_byte.len();
    sc.init(password, password.len());
    sc.encode(&mut crypt_str_byte, len);
    Ok(crypt_str_byte)
}
